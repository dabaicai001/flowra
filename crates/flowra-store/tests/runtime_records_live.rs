//! Live verification for schema v3 runtime document records.
//!
//! PostgreSQL uses the existing `FLOWRA_P02A_PG_*` environment and MySQL 8
//! the existing `FLOWRA_P02A_MYSQL_*` environment. Each test creates and
//! drops its own disposable database. Run explicitly:
//!
//! ```text
//! cargo test --locked -p flowra-store --test runtime_records_live -- --ignored --test-threads=1
//! ```
//!
//! The tests cover concurrent CAS, Missing/Revision/Conflict/Fenced
//! semantics, batch rollback for writes and deletes, sort/prefix/ordinal
//! listing, delete-then-reinsert revision reset, durability across a
//! reconnect, and the controlled v3 -> v2 -> v3 migration.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use flowra_store::{
    DeleteRecord, ExpectedRevision, METADATA_LATEST_SCHEMA, MetadataStore, MySqlConfig,
    MySqlMetadataStore, NewPlan, ObjectKind, ObjectRefInput, PgConfig, PgMetadataStore, PgSslMode,
    RecordMutation, RecordOrder, RecordWrite, RuntimeRecordsStore, StoreError, sha256_hex,
};
use serde_json::{Value, json};

static COUNTER: AtomicU64 = AtomicU64::new(1);

fn require_env(name: &str) -> String {
    std::env::var(name)
        .unwrap_or_else(|_| panic!("{name} is required for runtime record live tests"))
}

fn unique_suffix() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{nanos:x}{:x}", COUNTER.fetch_add(1, Ordering::Relaxed))
}

// ---------------------------------------------------------------------------
// PostgreSQL fixtures (same environment variables as p02a_live.rs).
// ---------------------------------------------------------------------------

fn pg_base_config() -> PgConfig {
    let host = require_env("FLOWRA_P02A_PG_HOST");
    let port: u16 = require_env("FLOWRA_P02A_PG_PORT")
        .parse()
        .expect("FLOWRA_P02A_PG_PORT must be a port number");
    let user = require_env("FLOWRA_P02A_PG_USER");
    let password = require_env("FLOWRA_P02A_PG_PASSWORD");
    let dbname = std::env::var("FLOWRA_P02A_PG_DB").unwrap_or_else(|_| "postgres".to_string());
    let mut config = PgConfig::new(host, port, user, password, dbname);
    match std::env::var("FLOWRA_P02A_PG_SSLMODE").as_deref() {
        Ok("verify-full") => {
            config.ssl_mode = PgSslMode::VerifyFull;
            config.ca_cert_pem = std::env::var("FLOWRA_P02A_PG_CA_CERT").ok();
        }
        Ok("disable") | Err(_) => config.ssl_mode = PgSslMode::Disable,
        Ok(other) => panic!("unsupported FLOWRA_P02A_PG_SSLMODE={other}"),
    }
    config
}

struct RawPg {
    client: tokio_postgres::Client,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for RawPg {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl RawPg {
    async fn open(config: &PgConfig) -> Self {
        assert_eq!(
            config.ssl_mode,
            PgSslMode::Disable,
            "the live test admin helper expects FLOWRA_P02A_PG_SSLMODE=disable"
        );
        let mut pg = tokio_postgres::Config::new();
        pg.host(&config.host)
            .port(config.port)
            .user(&config.user)
            .password(&config.password)
            .dbname(&config.dbname);
        let (client, connection) = pg
            .connect(tokio_postgres::NoTls)
            .await
            .expect("connect admin PostgreSQL");
        let task = tokio::spawn(async move {
            let _ = connection.await;
        });
        Self { client, task }
    }
}

struct PgTestDatabase {
    admin: PgConfig,
    config: PgConfig,
    name: String,
}

impl PgTestDatabase {
    async fn create(label: &str) -> Self {
        let admin = pg_base_config();
        let raw = RawPg::open(&admin).await;
        let mut name = format!("flowra_records_{label}_{}", unique_suffix());
        name.truncate(60);
        raw.client
            .batch_execute(&format!("CREATE DATABASE \"{name}\""))
            .await
            .expect("create isolated PostgreSQL test database");
        let mut config = admin.clone();
        config.dbname = name.clone();
        Self {
            admin,
            config,
            name,
        }
    }

    async fn drop_database(self) {
        let raw = RawPg::open(&self.admin).await;
        let _ = raw
            .client
            .batch_execute(&format!(
                "DROP DATABASE IF EXISTS \"{}\" WITH (FORCE)",
                self.name
            ))
            .await;
    }
}

// ---------------------------------------------------------------------------
// MySQL fixtures (same environment variables as mysql_live.rs).
// ---------------------------------------------------------------------------

fn mysql_base_configs() -> (MySqlConfig, MySqlConfig) {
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

fn mysql_admin_pool(admin: &MySqlConfig) -> mysql_async::Pool {
    let opts = mysql_async::OptsBuilder::default()
        .ip_or_hostname(admin.host.as_str())
        .tcp_port(admin.port)
        .user(Some(admin.user.as_str()))
        .pass(Some(admin.password.as_str()))
        .prefer_socket(false)
        .ssl_opts(None);
    mysql_async::Pool::new(opts)
}

struct MySqlTestDatabase {
    admin: mysql_async::Pool,
    config: MySqlConfig,
    name: String,
}

impl MySqlTestDatabase {
    async fn create(label: &str) -> Self {
        use mysql_async::prelude::*;

        let (admin_cfg, mut template) = mysql_base_configs();
        let admin = mysql_admin_pool(&admin_cfg);
        let mut name = format!("flowra_records_{label}_{}", unique_suffix());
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
        let opts = mysql_async::OptsBuilder::default()
            .ip_or_hostname(self.config.host.as_str())
            .tcp_port(self.config.port)
            .user(Some(self.config.user.as_str()))
            .pass(Some(self.config.password.as_str()))
            .db_name(Some(self.name.as_str()))
            .prefer_socket(false)
            .ssl_opts(None);
        mysql_async::Pool::new(opts)
            .get_conn()
            .await
            .expect("connect raw MySQL test database")
    }

    async fn drop_database(self) {
        use mysql_async::prelude::*;

        let mut conn = self.admin.get_conn().await.expect("connect admin MySQL");
        let _ = conn
            .query_drop(format!("DROP DATABASE IF EXISTS `{}`", self.name))
            .await;
    }
}

// ---------------------------------------------------------------------------
// Backend-independent runtime-record scenarios.
// ---------------------------------------------------------------------------

fn write(
    scope: &str,
    key: &str,
    expected: ExpectedRevision,
    sort_key: i64,
    value: Value,
) -> RecordWrite {
    RecordWrite {
        scope: scope.to_string(),
        key: key.to_string(),
        expected,
        sort_key,
        value,
    }
}

fn delete(scope: &str, key: &str, expected: ExpectedRevision) -> RecordMutation {
    RecordMutation::Delete(DeleteRecord {
        scope: scope.to_string(),
        key: key.to_string(),
        expected,
    })
}

fn keys(records: &[flowra_store::Record]) -> Vec<&str> {
    records.iter().map(|record| record.key.as_str()).collect()
}

async fn exercise_runtime_records<S: RuntimeRecordsStore>(store: &S) {
    let scope = "runtime-live";
    let list_scope = "runtime-list";

    // ---- input validation and missing reads -----------------------------
    assert_eq!(store.get_record(scope, "absent").await.unwrap(), None);
    assert!(matches!(
        store.get_record("", "key").await,
        Err(StoreError::InvalidInput(_))
    ));
    assert!(matches!(
        store.get_record(scope, &"k".repeat(513)).await,
        Err(StoreError::InvalidInput(_))
    ));
    assert!(matches!(
        store
            .list_records(scope, "", RecordOrder::OrdinalAscending, 0, 0)
            .await,
        Err(StoreError::InvalidInput(_))
    ));
    assert!(matches!(
        store
            .list_records(scope, "", RecordOrder::OrdinalAscending, 1001, 0)
            .await,
        Err(StoreError::InvalidInput(_))
    ));

    // ---- Missing insert, conflict, Any update, Revision CAS -------------
    let created = store
        .write_records(&[write(
            scope,
            "missing",
            ExpectedRevision::Missing,
            10,
            json!({"state": "v1"}),
        )])
        .await
        .unwrap();
    assert_eq!(created.len(), 1);
    assert_eq!(created[0].scope, scope);
    assert_eq!(created[0].key, "missing");
    assert_eq!(created[0].revision, 1);
    assert_eq!(created[0].sort_key, 10);
    assert_eq!(created[0].value, json!({"state": "v1"}));
    assert_eq!(
        store.get_record(scope, "missing").await.unwrap().unwrap(),
        created[0]
    );

    let error = store
        .write_records(&[write(
            scope,
            "missing",
            ExpectedRevision::Missing,
            11,
            json!({"state": "duplicate"}),
        )])
        .await
        .unwrap_err();
    assert!(matches!(error, StoreError::Conflict(_)), "{error:?}");
    let unchanged = store.get_record(scope, "missing").await.unwrap().unwrap();
    assert_eq!(unchanged.revision, 1);
    assert_eq!(unchanged.value, json!({"state": "v1"}));

    let updated = store
        .write_records(&[write(
            scope,
            "missing",
            ExpectedRevision::Any,
            12,
            json!({"state": "v2"}),
        )])
        .await
        .unwrap();
    assert_eq!(updated[0].revision, 2);
    assert_eq!(updated[0].sort_key, 12);
    assert_eq!(updated[0].value, json!({"state": "v2"}));

    let error = store
        .write_records(&[write(
            scope,
            "missing",
            ExpectedRevision::Revision(1),
            13,
            json!({"state": "stale"}),
        )])
        .await
        .unwrap_err();
    assert!(matches!(error, StoreError::Fenced(_)), "{error:?}");
    assert_eq!(
        store
            .get_record(scope, "missing")
            .await
            .unwrap()
            .unwrap()
            .revision,
        2
    );

    let error = store
        .write_records(&[write(
            scope,
            "never-created",
            ExpectedRevision::Revision(1),
            1,
            json!({"state": "nope"}),
        )])
        .await
        .unwrap_err();
    assert!(matches!(error, StoreError::Fenced(_)), "{error:?}");
    assert_eq!(
        store.get_record(scope, "never-created").await.unwrap(),
        None
    );

    let error = store
        .mutate_records(&[delete(
            scope,
            "never-created",
            ExpectedRevision::Revision(1),
        )])
        .await
        .unwrap_err();
    assert!(
        matches!(error, StoreError::Fenced(_)),
        "a revision delete of a missing record must be fenced: {error:?}"
    );

    let error = store
        .write_records(&[write(
            scope,
            "missing",
            ExpectedRevision::Revision(0),
            13,
            json!({"state": "zero"}),
        )])
        .await
        .unwrap_err();
    assert!(matches!(error, StoreError::Fenced(_)), "{error:?}");

    let updated = store
        .write_records(&[write(
            scope,
            "missing",
            ExpectedRevision::Revision(2),
            14,
            json!({"state": "v3"}),
        )])
        .await
        .unwrap();
    assert_eq!(updated[0].revision, 3);
    assert_eq!(updated[0].value, json!({"state": "v3"}));

    // ---- failed write batches roll back earlier entries ------------------
    let error = store
        .write_records(&[
            write(
                scope,
                "batch-write-rollback",
                ExpectedRevision::Any,
                1,
                json!({"step": 1}),
            ),
            write(
                scope,
                "missing",
                ExpectedRevision::Missing,
                2,
                json!({"step": 2}),
            ),
        ])
        .await
        .unwrap_err();
    assert!(matches!(error, StoreError::Conflict(_)), "{error:?}");
    assert_eq!(
        store
            .get_record(scope, "batch-write-rollback")
            .await
            .unwrap(),
        None
    );

    let error = store
        .write_records(&[
            write(
                scope,
                "batch-fenced-rollback",
                ExpectedRevision::Any,
                1,
                json!({"step": 1}),
            ),
            write(
                scope,
                "missing",
                ExpectedRevision::Revision(2),
                2,
                json!({"step": 2}),
            ),
        ])
        .await
        .unwrap_err();
    assert!(matches!(error, StoreError::Fenced(_)), "{error:?}");
    assert_eq!(
        store
            .get_record(scope, "batch-fenced-rollback")
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        store
            .get_record(scope, "missing")
            .await
            .unwrap()
            .unwrap()
            .revision,
        3
    );

    // A batch is applied sequentially: the second entry sees the first one,
    // and a failure still rolls the whole batch back.
    let error = store
        .write_records(&[
            write(
                scope,
                "sequential",
                ExpectedRevision::Any,
                1,
                json!({"step": 1}),
            ),
            write(
                scope,
                "sequential",
                ExpectedRevision::Missing,
                2,
                json!({"step": 2}),
            ),
        ])
        .await
        .unwrap_err();
    assert!(matches!(error, StoreError::Conflict(_)), "{error:?}");
    assert_eq!(store.get_record(scope, "sequential").await.unwrap(), None);

    let sequential = store
        .write_records(&[
            write(
                scope,
                "sequential",
                ExpectedRevision::Any,
                1,
                json!({"step": 1}),
            ),
            write(
                scope,
                "sequential",
                ExpectedRevision::Any,
                2,
                json!({"step": 2}),
            ),
            write(
                scope,
                "sequential",
                ExpectedRevision::Revision(2),
                3,
                json!({"step": 3}),
            ),
        ])
        .await
        .unwrap();
    assert_eq!(sequential.len(), 3);
    assert_eq!(
        sequential
            .iter()
            .map(|record| record.revision)
            .collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
    assert_eq!(sequential[0].value, json!({"step": 1}));
    assert_eq!(sequential[2].value, json!({"step": 3}));
    assert_eq!(
        store
            .get_record(scope, "sequential")
            .await
            .unwrap()
            .unwrap(),
        sequential[2]
    );

    // ---- conditional deletes, revision reset and rollback ---------------
    store
        .write_records(&[write(
            scope,
            "delete-me",
            ExpectedRevision::Missing,
            1,
            json!({"alive": true}),
        )])
        .await
        .unwrap();

    let error = store
        .mutate_records(&[delete(scope, "delete-me", ExpectedRevision::Revision(2))])
        .await
        .unwrap_err();
    assert!(matches!(error, StoreError::Fenced(_)), "{error:?}");
    assert!(
        store
            .get_record(scope, "delete-me")
            .await
            .unwrap()
            .is_some()
    );

    let error = store
        .mutate_records(&[delete(scope, "delete-me", ExpectedRevision::Missing)])
        .await
        .unwrap_err();
    assert!(matches!(error, StoreError::InvalidInput(_)), "{error:?}");
    assert!(
        store
            .get_record(scope, "delete-me")
            .await
            .unwrap()
            .is_some()
    );

    let deleted = store
        .mutate_records(&[delete(scope, "delete-me", ExpectedRevision::Revision(1))])
        .await
        .unwrap();
    assert_eq!(deleted, vec![None]);
    assert_eq!(store.get_record(scope, "delete-me").await.unwrap(), None);
    // Any deletes an absent record as a successful no-op.
    let deleted = store
        .mutate_records(&[delete(scope, "delete-me", ExpectedRevision::Any)])
        .await
        .unwrap();
    assert_eq!(deleted, vec![None]);

    let reborn = store
        .write_records(&[write(
            scope,
            "delete-me",
            ExpectedRevision::Missing,
            2,
            json!({"reborn": true}),
        )])
        .await
        .unwrap();
    assert_eq!(reborn[0].revision, 1);
    assert_eq!(reborn[0].value, json!({"reborn": true}));

    store
        .write_records(&[
            write(
                scope,
                "keep-delete",
                ExpectedRevision::Missing,
                1,
                json!({"keep": true}),
            ),
            write(
                scope,
                "drop-delete",
                ExpectedRevision::Missing,
                2,
                json!({"drop": true}),
            ),
        ])
        .await
        .unwrap();
    let error = store
        .mutate_records(&[
            delete(scope, "drop-delete", ExpectedRevision::Revision(1)),
            delete(scope, "keep-delete", ExpectedRevision::Revision(5)),
        ])
        .await
        .unwrap_err();
    assert!(matches!(error, StoreError::Fenced(_)), "{error:?}");
    assert!(
        store
            .get_record(scope, "drop-delete")
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        store
            .get_record(scope, "keep-delete")
            .await
            .unwrap()
            .is_some()
    );

    let mixed = store
        .mutate_records(&[
            delete(scope, "drop-delete", ExpectedRevision::Revision(1)),
            RecordMutation::Write(write(
                scope,
                "written-after-delete",
                ExpectedRevision::Missing,
                3,
                json!({"written": true}),
            )),
        ])
        .await
        .unwrap();
    assert_eq!(mixed.len(), 2);
    assert_eq!(mixed[0], None);
    let written = mixed[1].as_ref().expect("write returns a record");
    assert_eq!(written.key, "written-after-delete");
    assert_eq!(written.revision, 1);
    assert_eq!(store.get_record(scope, "drop-delete").await.unwrap(), None);
    assert!(
        store
            .get_record(scope, "written-after-delete")
            .await
            .unwrap()
            .is_some()
    );

    // A delete followed by a write of the same key in one batch sees the
    // earlier mutation and starts the new row again at revision 1.
    store
        .write_records(&[write(
            scope,
            "replace",
            ExpectedRevision::Missing,
            1,
            json!({"version": 1}),
        )])
        .await
        .unwrap();
    let replaced = store
        .mutate_records(&[
            delete(scope, "replace", ExpectedRevision::Revision(1)),
            RecordMutation::Write(write(
                scope,
                "replace",
                ExpectedRevision::Missing,
                2,
                json!({"version": 2}),
            )),
        ])
        .await
        .unwrap();
    assert_eq!(replaced.len(), 2);
    assert_eq!(replaced[0], None);
    let replacement = replaced[1]
        .as_ref()
        .expect("replacement write returns a record");
    assert_eq!(replacement.key, "replace");
    assert_eq!(replacement.revision, 1);
    assert_eq!(replacement.sort_key, 2);
    assert_eq!(replacement.value, json!({"version": 2}));
    assert_eq!(
        store.get_record(scope, "replace").await.unwrap().unwrap(),
        *replacement
    );

    // ---- ordering, prefix, pagination and scope isolation ---------------
    store
        .write_records(&[
            write(
                list_scope,
                "job:a",
                ExpectedRevision::Missing,
                5,
                json!({"k": "a"}),
            ),
            write(
                list_scope,
                "job:b",
                ExpectedRevision::Missing,
                9,
                json!({"k": "b"}),
            ),
            write(
                list_scope,
                "job:c",
                ExpectedRevision::Missing,
                9,
                json!({"k": "c"}),
            ),
            write(
                list_scope,
                "job:d",
                ExpectedRevision::Missing,
                1,
                json!({"k": "d"}),
            ),
            write(
                list_scope,
                "other",
                ExpectedRevision::Missing,
                100,
                json!({"k": "other"}),
            ),
        ])
        .await
        .unwrap();

    let by_ordinal = store
        .list_records(list_scope, "job:", RecordOrder::OrdinalAscending, 100, 0)
        .await
        .unwrap();
    assert_eq!(keys(&by_ordinal), vec!["job:a", "job:b", "job:c", "job:d"]);
    let by_sort = store
        .list_records(list_scope, "job:", RecordOrder::SortDescending, 100, 0)
        .await
        .unwrap();
    assert_eq!(keys(&by_sort), vec!["job:b", "job:c", "job:a", "job:d"]);

    let ordinal_page = store
        .list_records(list_scope, "job:", RecordOrder::OrdinalAscending, 2, 1)
        .await
        .unwrap();
    assert_eq!(keys(&ordinal_page), vec!["job:b", "job:c"]);
    let sort_page = store
        .list_records(list_scope, "job:", RecordOrder::SortDescending, 2, 1)
        .await
        .unwrap();
    assert_eq!(keys(&sort_page), vec!["job:c", "job:a"]);
    assert!(
        store
            .list_records(list_scope, "job:", RecordOrder::OrdinalAscending, 10, 99)
            .await
            .unwrap()
            .is_empty()
    );

    let all_in_scope = store
        .list_records(list_scope, "", RecordOrder::OrdinalAscending, 100, 0)
        .await
        .unwrap();
    assert_eq!(
        keys(&all_in_scope),
        vec!["job:a", "job:b", "job:c", "job:d", "other"]
    );

    // Updating a record never moves its ordinal, but does move sort order.
    store
        .write_records(&[write(
            list_scope,
            "job:a",
            ExpectedRevision::Any,
            20,
            json!({"k": "a-updated"}),
        )])
        .await
        .unwrap();
    let by_ordinal = store
        .list_records(list_scope, "job:", RecordOrder::OrdinalAscending, 100, 0)
        .await
        .unwrap();
    assert_eq!(keys(&by_ordinal), vec!["job:a", "job:b", "job:c", "job:d"]);
    let by_sort = store
        .list_records(list_scope, "job:", RecordOrder::SortDescending, 100, 0)
        .await
        .unwrap();
    assert_eq!(keys(&by_sort), vec!["job:a", "job:b", "job:c", "job:d"]);

    // Another scope with the same keys is invisible from list_scope.
    store
        .write_records(&[write(
            "runtime-other",
            "job:a",
            ExpectedRevision::Missing,
            1,
            json!({"scope": "other"}),
        )])
        .await
        .unwrap();
    let other_scope = store
        .list_records(
            "runtime-other",
            "job:",
            RecordOrder::OrdinalAscending,
            100,
            0,
        )
        .await
        .unwrap();
    assert_eq!(keys(&other_scope), vec!["job:a"]);
    assert_eq!(other_scope[0].value, json!({"scope": "other"}));
    assert_eq!(
        store.get_record("runtime-other", "job:b").await.unwrap(),
        None
    );
    assert_eq!(
        store
            .get_record(list_scope, "job:b")
            .await
            .unwrap()
            .unwrap()
            .key,
        "job:b"
    );

    // Scope and key comparison are case-sensitive.
    store
        .write_records(&[
            write(
                list_scope,
                "Case",
                ExpectedRevision::Missing,
                1,
                json!({"case": "upper"}),
            ),
            write(
                list_scope,
                "case",
                ExpectedRevision::Missing,
                1,
                json!({"case": "lower"}),
            ),
            write(
                "Runtime-List",
                "Case",
                ExpectedRevision::Missing,
                1,
                json!({"case": "other-scope"}),
            ),
        ])
        .await
        .unwrap();
    let upper = store
        .list_records(list_scope, "Case", RecordOrder::OrdinalAscending, 100, 0)
        .await
        .unwrap();
    assert_eq!(keys(&upper), vec!["Case"]);
    let lower = store
        .list_records(list_scope, "case", RecordOrder::OrdinalAscending, 100, 0)
        .await
        .unwrap();
    assert_eq!(keys(&lower), vec!["case"]);
    assert!(
        store
            .get_record("Runtime-List", "Case")
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(store.get_record(list_scope, "CASE").await.unwrap(), None);

    // LIKE metacharacters in a prefix are literal bytes.
    let prefix_scope = "runtime-prefix";
    store
        .write_records(&[
            write(
                prefix_scope,
                "100%_done",
                ExpectedRevision::Missing,
                1,
                json!({"p": 1}),
            ),
            write(
                prefix_scope,
                "100XXdone",
                ExpectedRevision::Missing,
                2,
                json!({"p": 2}),
            ),
            write(
                prefix_scope,
                "plain",
                ExpectedRevision::Missing,
                3,
                json!({"p": 3}),
            ),
        ])
        .await
        .unwrap();
    let literal = store
        .list_records(prefix_scope, "100%_", RecordOrder::OrdinalAscending, 100, 0)
        .await
        .unwrap();
    assert_eq!(keys(&literal), vec!["100%_done"]);
    let all_prefix = store
        .list_records(prefix_scope, "", RecordOrder::OrdinalAscending, 100, 0)
        .await
        .unwrap();
    assert_eq!(keys(&all_prefix), vec!["100%_done", "100XXdone", "plain"]);

    // ---- records verified after reconnecting in the caller ---------------
    store
        .write_records(&[
            write(
                "runtime-persist",
                "alpha",
                ExpectedRevision::Missing,
                2,
                json!({"count": 1}),
            ),
            write(
                "runtime-persist",
                "beta",
                ExpectedRevision::Missing,
                1,
                json!({"count": 2}),
            ),
        ])
        .await
        .unwrap();
}

async fn verify_persisted_records<S: RuntimeRecordsStore>(store: &S) {
    let alpha = store
        .get_record("runtime-persist", "alpha")
        .await
        .unwrap()
        .expect("alpha must survive reconnect");
    assert_eq!(alpha.revision, 1);
    assert_eq!(alpha.sort_key, 2);
    assert_eq!(alpha.value, json!({"count": 1}));
    let beta = store
        .get_record("runtime-persist", "beta")
        .await
        .unwrap()
        .expect("beta must survive reconnect");
    assert_eq!(beta.revision, 1);
    assert_eq!(beta.value, json!({"count": 2}));

    let sorted = store
        .list_records("runtime-persist", "", RecordOrder::SortDescending, 100, 0)
        .await
        .unwrap();
    assert_eq!(keys(&sorted), vec!["alpha", "beta"]);
    assert_eq!(
        store
            .get_record("runtime-list", "job:a")
            .await
            .unwrap()
            .expect("updated record must survive reconnect")
            .revision,
        2
    );
}

/// Two independent stores race to update the same revision. The database
/// must let exactly one win; the other observes `Fenced`.
async fn concurrent_cas_has_one_winner<S: RuntimeRecordsStore>(left: &S, right: &S) {
    let scope = "runtime-cas";
    left.write_records(&[write(
        scope,
        "race",
        ExpectedRevision::Missing,
        1,
        json!({"winner": "none"}),
    )])
    .await
    .unwrap();

    let left_write = write(
        scope,
        "race",
        ExpectedRevision::Revision(1),
        10,
        json!({"winner": "left"}),
    );
    let right_write = write(
        scope,
        "race",
        ExpectedRevision::Revision(1),
        20,
        json!({"winner": "right"}),
    );
    let (left_result, right_result) = tokio::join!(
        left.write_records(std::slice::from_ref(&left_write)),
        right.write_records(std::slice::from_ref(&right_write))
    );
    let winners = [&left_result, &right_result]
        .iter()
        .filter(|result| result.is_ok())
        .count();
    let fenced = [&left_result, &right_result]
        .iter()
        .filter(|result| matches!(result, Err(StoreError::Fenced(_))))
        .count();
    assert_eq!(
        (winners, fenced),
        (1, 1),
        "exactly one concurrent CAS must win: {left_result:?} / {right_result:?}"
    );

    let final_record = left
        .get_record(scope, "race")
        .await
        .unwrap()
        .expect("raced record must exist");
    assert_eq!(final_record.revision, 2);
    if left_result.is_ok() {
        assert_eq!(final_record.value, json!({"winner": "left"}));
        assert_eq!(final_record.sort_key, 10);
    } else {
        assert_eq!(final_record.value, json!({"winner": "right"}));
        assert_eq!(final_record.sort_key, 20);
    }
}

// ---------------------------------------------------------------------------
// PostgreSQL live test.
// ---------------------------------------------------------------------------

#[tokio::test]
#[ignore = "requires real FLOWRA_P02A_PG_* PostgreSQL"]
async fn postgres_coordinator_takeover_fences_old_writes_and_release() {
    let db = PgTestDatabase::create("lease").await;
    {
        let mut a = PgMetadataStore::connect(&db.config).await.unwrap();
        a.migrate_to(3).await.unwrap();
        let mut b = PgMetadataStore::connect(&db.config).await.unwrap();
        assert!(a.try_lead("a", 5999).await.is_err());
        let (first, second) = tokio::join!(a.try_lead("same", 6000), b.try_lead("same", 6000));
        let (mut old, mut next) = match (first.unwrap(), second.unwrap()) {
            (Some(1), None) => (a, b),
            (None, Some(1)) => (b, a),
            other => panic!("unexpected election: {other:?}"),
        };
        old.renew_leadership().await.unwrap();
        let job = write("dispatch.job", "a", ExpectedRevision::Any, 0, json!(1));
        old.write_records(std::slice::from_ref(&job)).await.unwrap();
        for scope in ["dispatch.active", "checkpoint.run", "management.sync"] {
            assert!(matches!(
                next.mutate_records(&[delete(scope, "a", ExpectedRevision::Any)])
                    .await,
                Err(StoreError::Fenced(_))
            ));
        }
        assert_eq!(next.try_lead("same", 6000).await.unwrap(), None);
        tokio::time::sleep(std::time::Duration::from_millis(6100)).await;
        assert!(matches!(
            old.renew_leadership().await,
            Err(StoreError::Fenced(_))
        ));
        assert!(matches!(
            old.write_records(std::slice::from_ref(&job)).await,
            Err(StoreError::Fenced(_))
        ));
        assert_eq!(next.try_lead("same", 6000).await.unwrap(), Some(2));
        assert!(matches!(
            old.release_leadership().await,
            Err(StoreError::Fenced(_))
        ));
        assert!(matches!(
            old.try_lead("same", 6000).await,
            Err(StoreError::Fenced(_))
        ));
        let stale = [
            delete("dispatch.job", "a", ExpectedRevision::Any),
            RecordMutation::Write(write(
                "checkpoint.run",
                "a",
                ExpectedRevision::Any,
                0,
                json!("stale"),
            )),
        ];
        assert!(matches!(
            old.mutate_records(&stale).await,
            Err(StoreError::Fenced(_))
        ));
        assert_eq!(
            next.get_record("dispatch.job", "a")
                .await
                .unwrap()
                .unwrap()
                .revision,
            1
        );
        assert!(
            next.get_record("checkpoint.run", "a")
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            next.get_record("\x01flowra.coordinator.v1", "leader")
                .await
                .is_err()
        );
        next.renew_leadership().await.unwrap();
        next.write_records(&[job]).await.unwrap();
        next.release_leadership().await.unwrap();
        assert!(matches!(
            next.mutate_records(&stale).await,
            Err(StoreError::Fenced(_))
        ));
        let mut third = PgMetadataStore::connect(&db.config).await.unwrap();
        assert_eq!(third.try_lead("third", 6000).await.unwrap(), Some(3));
    }
    db.drop_database().await;
}

#[tokio::test]
#[ignore = "requires real FLOWRA_P02A_PG_* PostgreSQL"]
async fn postgres_runtime_records_are_atomic_versioned_and_persistent() {
    let db = PgTestDatabase::create("records").await;
    let mut store = PgMetadataStore::connect(&db.config).await.unwrap();
    assert_eq!(store.schema_version().await.unwrap(), 0);
    assert_eq!(
        store.migrate_to(METADATA_LATEST_SCHEMA).await.unwrap(),
        METADATA_LATEST_SCHEMA
    );
    assert_eq!(store.schema_version().await.unwrap(), 3);

    exercise_runtime_records(&store).await;

    let other = PgMetadataStore::connect(&db.config).await.unwrap();
    concurrent_cas_has_one_winner(&store, &other).await;
    drop(other);

    drop(store);
    let mut store = PgMetadataStore::connect(&db.config).await.unwrap();
    verify_persisted_records(&store).await;

    // v1 and v2 data that must survive dropping the v3 table.
    let plan = NewPlan {
        plan_id: "plan-records".to_string(),
        task_id: "task-records".to_string(),
        version: 1,
        digest: sha256_hex(b"records-plan"),
        document: json!({"nodes": [], "edges": []}),
    };
    let (stored_plan, created) = store.put_plan(plan, None).await.unwrap();
    assert!(created);
    let reference = ObjectRefInput {
        owner_kind: "checkpoint".to_string(),
        owner_id: "ckpt-records".to_string(),
        object_kind: ObjectKind::Snapshot,
        digest: sha256_hex(b"records-object"),
        size_bytes: 32,
    };
    let (stored_ref, created) = store.register_object_ref(reference, None).await.unwrap();
    assert!(created);
    store
        .write_records(&[write(
            "runtime-rollback",
            "gone",
            ExpectedRevision::Any,
            1,
            json!({"present": true}),
        )])
        .await
        .unwrap();

    assert_eq!(store.migrate_to(2).await.unwrap(), 2);
    assert_eq!(store.schema_version().await.unwrap(), 2);
    assert!(matches!(
        store.get_record("runtime-rollback", "gone").await,
        Err(StoreError::UnsupportedVersion(_))
    ));
    let raw = RawPg::open(&db.config).await;
    let dropped: bool = raw
        .client
        .query_one("SELECT to_regclass('flowra_runtime_records') IS NULL", &[])
        .await
        .unwrap()
        .get(0);
    assert!(dropped, "v3 -> v2 must drop flowra_runtime_records");
    drop(raw);

    assert_eq!(
        store.get_plan("plan-records", 1).await.unwrap().unwrap(),
        stored_plan
    );
    assert_eq!(
        store
            .list_object_refs("checkpoint", "ckpt-records")
            .await
            .unwrap(),
        vec![stored_ref.clone()]
    );

    assert_eq!(store.migrate_to(3).await.unwrap(), 3);
    assert_eq!(store.schema_version().await.unwrap(), 3);
    assert!(
        store
            .list_records(
                "runtime-rollback",
                "",
                RecordOrder::OrdinalAscending,
                100,
                0
            )
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store.get_record("runtime-rollback", "gone").await.unwrap(),
        None
    );
    assert_eq!(
        store.get_plan("plan-records", 1).await.unwrap().unwrap(),
        stored_plan
    );
    assert_eq!(
        store
            .list_object_refs("checkpoint", "ckpt-records")
            .await
            .unwrap(),
        vec![stored_ref]
    );
    let reborn = store
        .write_records(&[write(
            "runtime-rollback",
            "gone",
            ExpectedRevision::Missing,
            1,
            json!({"reborn": true}),
        )])
        .await
        .unwrap();
    assert_eq!(reborn[0].revision, 1);

    drop(store);
    db.drop_database().await;
}

// ---------------------------------------------------------------------------
// MySQL 8 live test.
// ---------------------------------------------------------------------------

#[tokio::test]
#[ignore = "requires real MySQL 8 via FLOWRA_P02A_MYSQL_*"]
async fn mysql_runtime_records_are_atomic_versioned_and_persistent() {
    let db = MySqlTestDatabase::create("records").await;
    let mut store = MySqlMetadataStore::connect(&db.config).await.unwrap();
    assert_eq!(store.schema_version().await.unwrap(), 0);
    assert_eq!(
        store.migrate_to(METADATA_LATEST_SCHEMA).await.unwrap(),
        METADATA_LATEST_SCHEMA
    );
    assert_eq!(store.schema_version().await.unwrap(), 3);

    exercise_runtime_records(&store).await;

    let other = MySqlMetadataStore::connect(&db.config).await.unwrap();
    concurrent_cas_has_one_winner(&store, &other).await;
    drop(other);

    drop(store);
    let mut store = MySqlMetadataStore::connect(&db.config).await.unwrap();
    verify_persisted_records(&store).await;

    let plan = NewPlan {
        plan_id: "plan-records".to_string(),
        task_id: "task-records".to_string(),
        version: 1,
        digest: sha256_hex(b"records-plan"),
        document: json!({"nodes": [], "edges": []}),
    };
    let (stored_plan, created) = store.put_plan(plan, None).await.unwrap();
    assert!(created);
    let reference = ObjectRefInput {
        owner_kind: "checkpoint".to_string(),
        owner_id: "ckpt-records".to_string(),
        object_kind: ObjectKind::Snapshot,
        digest: sha256_hex(b"records-object"),
        size_bytes: 32,
    };
    let (stored_ref, created) = store.register_object_ref(reference, None).await.unwrap();
    assert!(created);
    store
        .write_records(&[write(
            "runtime-rollback",
            "gone",
            ExpectedRevision::Any,
            1,
            json!({"present": true}),
        )])
        .await
        .unwrap();

    assert_eq!(store.migrate_to(2).await.unwrap(), 2);
    assert_eq!(store.schema_version().await.unwrap(), 2);
    assert!(matches!(
        store.get_record("runtime-rollback", "gone").await,
        Err(StoreError::UnsupportedVersion(_))
    ));
    {
        use mysql_async::prelude::*;

        let mut raw = db.raw().await;
        let remaining: i64 = raw
            .exec_first(
                "SELECT COUNT(*) FROM information_schema.tables \
                 WHERE table_schema = ? AND table_name = 'flowra_runtime_records'",
                (db.name.as_str(),),
            )
            .await
            .unwrap()
            .unwrap_or(-1);
        assert_eq!(remaining, 0, "v3 -> v2 must drop flowra_runtime_records");
    }

    assert_eq!(
        store.get_plan("plan-records", 1).await.unwrap().unwrap(),
        stored_plan
    );
    assert_eq!(
        store
            .list_object_refs("checkpoint", "ckpt-records")
            .await
            .unwrap(),
        vec![stored_ref.clone()]
    );

    assert_eq!(store.migrate_to(3).await.unwrap(), 3);
    assert_eq!(store.schema_version().await.unwrap(), 3);
    assert!(
        store
            .list_records(
                "runtime-rollback",
                "",
                RecordOrder::OrdinalAscending,
                100,
                0
            )
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store.get_record("runtime-rollback", "gone").await.unwrap(),
        None
    );
    assert_eq!(
        store.get_plan("plan-records", 1).await.unwrap().unwrap(),
        stored_plan
    );
    assert_eq!(
        store
            .list_object_refs("checkpoint", "ckpt-records")
            .await
            .unwrap(),
        vec![stored_ref]
    );
    let reborn = store
        .write_records(&[write(
            "runtime-rollback",
            "gone",
            ExpectedRevision::Missing,
            1,
            json!({"reborn": true}),
        )])
        .await
        .unwrap();
    assert_eq!(reborn[0].revision, 1);

    drop(store);
    db.drop_database().await;
}
