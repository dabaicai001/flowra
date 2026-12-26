//! Real-service P05 target connector verification. Run only through
//! `scripts/test_p05_mysql_sink.py` in its disposable Linux fixture.

use flowra_mysql_sink::{MysqlSink, SchemaPolicy, TargetFence, output};
use flowra_mysql_source::{Connector, Limits, build_mysql_pool, load_profile};
use flowra_native_sdk::{API_VERSION, MAX_FRAME_BYTES, NativeRequest, NativeResponse};
use mysql_async::prelude::*;
use mysql_async::{Conn, Pool};
use serde_json::Value as Json;
use std::process::Stdio;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::{Child, Command};

fn require_env(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("missing environment variable {name}"))
}

fn source_profile_name() -> String {
    std::env::var("FLOWRA_P05_SOURCE_PROFILE").unwrap_or_else(|_| "source".into())
}

fn target_profile_name() -> String {
    std::env::var("FLOWRA_P05_TARGET_PROFILE").unwrap_or_else(|_| "target".into())
}

async fn source() -> Connector {
    let profile = load_profile(&source_profile_name()).expect("source profile");
    Connector::open(profile)
        .await
        .expect("open source connector")
}

async fn sink() -> MysqlSink {
    let profile = load_profile(&target_profile_name()).expect("target profile");
    MysqlSink::open(profile)
        .await
        .expect("open target connector")
}

fn writer_pool(result: &Connector) -> Pool {
    build_mysql_pool(result.profile(), 8).expect("source writer pool")
}

async fn fresh(conn: &mut Conn, sql: &str) {
    conn.query_drop(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

async fn scalar_i64(conn: &mut Conn, sql: &str) -> i64 {
    let value: Option<i64> = conn.query_first(sql).await.unwrap();
    value.expect("scalar value")
}

async fn target_orders(conn: &mut Conn) -> Vec<(i64, String, Option<String>)> {
    let mut rows = conn
        .query_iter("SELECT id, note, CAST(amount AS CHAR) FROM orders ORDER BY id")
        .await
        .unwrap();
    let mut output = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        output.push((
            row.get::<i64, _>(0).unwrap(),
            row.get::<String, _>(1).unwrap(),
            row.get::<Option<String>, _>(2).unwrap(),
        ));
    }
    output
}

async fn target_schema_items(conn: &mut Conn) -> Vec<(i64, String, Option<String>)> {
    let mut rows = conn
        .query_iter("SELECT id, note, CAST(amount AS CHAR) FROM schema_items ORDER BY id")
        .await
        .unwrap();
    let mut output = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        output.push((
            row.get::<i64, _>(0).unwrap(),
            row.get::<String, _>(1).unwrap(),
            row.get::<Option<String>, _>(2).unwrap(),
        ));
    }
    output
}

async fn target_rebase_items(conn: &mut Conn) -> Vec<(i64, String)> {
    let mut rows = conn
        .query_iter("SELECT id, note FROM rebase_items ORDER BY id")
        .await
        .unwrap();
    let mut output = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        output.push((
            row.get::<i64, _>(0).unwrap(),
            row.get::<String, _>(1).unwrap(),
        ));
    }
    output
}

struct Plugin {
    child: Child,
    serial: u64,
}

impl Plugin {
    fn start() -> Self {
        let child = Command::new(require_env("FLOWRA_P05_PLUGIN_BIN"))
            .env_clear()
            .env(
                "FLOWRA_NATIVE_PROFILES",
                std::env::var("FLOWRA_NATIVE_PROFILES").unwrap(),
            )
            .env("FLOWRA_VAULT", std::env::var("FLOWRA_VAULT").unwrap())
            .env(
                "FLOWRA_VAULT_KEY_FILE",
                std::env::var("FLOWRA_VAULT_KEY_FILE").unwrap(),
            )
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        Self { child, serial: 0 }
    }

    async fn request(
        &mut self,
        operation: &str,
        config: Json,
        input: Json,
    ) -> (NativeResponse, usize) {
        self.serial += 1;
        let frame = serde_json::to_vec(&NativeRequest {
            api_version: API_VERSION.into(),
            id: self.serial,
            operation: operation.into(),
            config,
            input,
        })
        .unwrap();
        let stdin = self.child.stdin.as_mut().unwrap();
        stdin.write_u32(frame.len() as u32).await.unwrap();
        stdin.write_all(&frame).await.unwrap();
        stdin.flush().await.unwrap();
        let stdout = self.child.stdout.as_mut().unwrap();
        let len = stdout.read_u32().await.unwrap() as usize;
        assert!((1..=MAX_FRAME_BYTES).contains(&len));
        let mut bytes = vec![0; len];
        stdout.read_exact(&mut bytes).await.unwrap();
        let response: NativeResponse = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(response.id, self.serial);
        assert_eq!(response.api_version, API_VERSION);
        (response, len)
    }
}

fn assert_output(value: &Json) {
    assert_eq!(value["sink"]["output"], output());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires scripts/test_p05_mysql_sink.py real services"]
async fn live_07_range_barrier_replays_full_window_and_enforces_empty_target() {
    use serde_json::json;
    let planner = source().await;
    let merger = source().await;
    let sink = sink().await;
    let mut writer = writer_pool(&planner).get_conn().await.unwrap();
    let mut target = build_mysql_pool(sink.profile(), 2)
        .unwrap()
        .get_conn()
        .await
        .unwrap();
    for conn in [&mut writer, &mut target] {
        fresh(
            conn,
            "CREATE TABLE split_keys(id BIGINT PRIMARY KEY,v INT NOT NULL) ENGINE=InnoDB",
        )
        .await;
    }
    fresh(
        &mut writer,
        "INSERT INTO split_keys VALUES(-20,1),(-10,2),(0,3),(10,4),(20,5),(30,6),(40,7),(50,8)",
    )
    .await;
    let limits = Limits {
        binlog_batch_changes: 1,
        binlog_batch_bytes: 1,
        ..Limits::default()
    };
    let table = "split_keys";
    let id = "p07-split";
    let plan = planner
        .range_snapshot(
            table,
            id,
            &json!({"version":1,"stage":"plan","count":4}),
            &limits,
        )
        .await
        .unwrap()["snapshot"]["plan"]
        .clone();
    assert_eq!(plan["cuts"], json!(["0", "20", "40"]));
    let mut parts = Vec::new();
    for index in 0..4 {
        let read = json!({"version":1,"stage":"read","index":index,"plan":plan});
        let worker = source().await;
        let result = worker
            .range_snapshot(table, id, &read, &limits)
            .await
            .unwrap();
        let part = result["snapshot"]["part"].as_str().unwrap();
        assert!(planner.store().get_handle(part).await.is_err());
        assert!(sink.apply(part, SchemaPolicy::Block).await.is_err());
        parts.push(part.to_owned());
        if index == 0 {
            fresh(
                &mut writer,
                "UPDATE split_keys SET id=99, v=11 WHERE id=-20",
            )
            .await;
            fresh(&mut writer, "INSERT INTO split_keys VALUES(-11,22)").await;
            fresh(&mut writer, "DELETE FROM split_keys WHERE id=10").await;
            fresh(&mut writer, "UPDATE split_keys SET id=-100 WHERE id=20").await;
        }
        if index == 1 {
            fresh(&mut writer, "UPDATE split_keys SET v=33 WHERE id=0").await;
            fresh(&mut writer, "DELETE FROM split_keys WHERE id=-10").await;
        }
    }
    let merge = json!({"version":1,"stage":"merge","plan":plan,"parts":parts});
    let mut duplicate = merge.clone();
    duplicate["parts"][1] = duplicate["parts"][0].clone();
    assert_eq!(
        merger
            .range_snapshot(table, id, &duplicate, &limits)
            .await
            .unwrap_err()
            .code,
        "range_part_mismatch"
    );
    assert_eq!(
        merger
            .range_snapshot(table, "wrong", &merge, &limits)
            .await
            .unwrap_err()
            .code,
        "range_plan_mismatch"
    );
    let mut changed = merge.clone();
    changed["plan"]["cuts"][1] = json!("18");
    assert_eq!(
        merger
            .range_snapshot(table, id, &changed, &limits)
            .await
            .unwrap_err()
            .code,
        "range_plan_mismatch"
    );
    let mut incomplete = merge.clone();
    incomplete["parts"].as_array_mut().unwrap().pop();
    assert_eq!(
        merger
            .range_snapshot(table, id, &incomplete, &limits)
            .await
            .unwrap_err()
            .code,
        "snapshot_incomplete"
    );
    let result = merger
        .range_snapshot(table, id, &merge, &limits)
        .await
        .unwrap();
    let snapshot = &result["snapshot"];
    assert_eq!(snapshot["transactions"], 6);
    assert_eq!(snapshot["shardCount"], 4);
    assert_eq!(snapshot["planDigest"], plan["digest"]);
    let batch = snapshot["handle"].as_str().unwrap();
    let fence = TargetFence {
        sync_id: id.into(),
        generation: 1,
        attempt: 1,
    };
    let status = sink.test(Some(table)).await.unwrap();
    assert_eq!(status["sink"]["requireEmptyVersion"], 1);
    assert_eq!(status["sink"]["hasExistingRows"], false);
    fresh(&mut target, "START TRANSACTION").await;
    fresh(&mut target, "INSERT INTO split_keys VALUES (222,444)").await;
    let (guarded, _) = tokio::join!(
        sink.apply_guarded(batch, SchemaPolicy::Block, None, Some(&fence), true),
        async {
            tokio::time::sleep(std::time::Duration::from_millis(150)).await;
            fresh(&mut target, "COMMIT").await;
        },
    );
    assert_eq!(guarded.unwrap_err().code, "target_not_empty");
    assert_eq!(
        scalar_i64(&mut target, "SELECT v FROM split_keys WHERE id=222").await,
        444
    );
    assert!(sink.test(Some(table)).await.unwrap()["sink"]["ledger"].is_null());
    fresh(&mut target, "DELETE FROM split_keys WHERE id=222").await;
    let success = sink
        .apply_guarded(batch, SchemaPolicy::Block, None, Some(&fence), true)
        .await
        .unwrap();
    assert_eq!(success["sink"]["seq"], 1);
    let retry = sink
        .apply_guarded(batch, SchemaPolicy::Block, None, Some(&fence), true)
        .await
        .unwrap();
    assert_eq!(retry["sink"]["alreadyApplied"], true);
    let foreign = TargetFence {
        sync_id: "foreign".into(),
        ..fence.clone()
    };
    assert_eq!(
        sink.apply_guarded(batch, SchemaPolicy::Block, None, Some(&foreign), true)
            .await
            .unwrap_err()
            .code,
        "sink_fence_owner_mismatch"
    );
    let expected: Vec<(i64, i32)> = writer
        .query("SELECT id,v FROM split_keys ORDER BY id")
        .await
        .unwrap();
    let actual: Vec<(i64, i32)> = target
        .query("SELECT id,v FROM split_keys ORDER BY id")
        .await
        .unwrap();
    assert_eq!(actual, expected);
    fresh(&mut writer, "UPDATE split_keys SET id=777 WHERE id=-100").await;
    let delta = planner
        .snapshot(table, id, Some(batch), &limits)
        .await
        .unwrap();
    assert_eq!(delta.handle.changes, 1);
    assert_eq!(
        sink.apply_guarded(
            &delta.handle.handle,
            SchemaPolicy::Block,
            None,
            Some(&fence),
            true
        )
        .await
        .unwrap_err()
        .code,
        "guarded_base_required"
    );
    let next = TargetFence {
        attempt: 2,
        ..fence
    };
    sink.apply_with_fence(&delta.handle.handle, SchemaPolicy::Block, None, Some(&next))
        .await
        .unwrap();
    let expected: Vec<(i64, i32)> = writer
        .query("SELECT id,v FROM split_keys ORDER BY id")
        .await
        .unwrap();
    let actual: Vec<(i64, i32)> = target
        .query("SELECT id,v FROM split_keys ORDER BY id")
        .await
        .unwrap();
    assert_eq!(actual, expected);
    fresh(&mut writer, "TRUNCATE TABLE split_keys").await;
    assert_eq!(
        merger
            .range_snapshot(table, id, &merge, &limits)
            .await
            .unwrap_err()
            .code,
        "range_ddl_detected"
    );
    assert_eq!(
        planner
            .snapshot(table, id, Some(&delta.handle.handle), &limits)
            .await
            .expect_err("TRUNCATE must not produce an empty successful delta")
            .code,
        "schema_changed"
    );
}

#[tokio::test]
#[ignore = "requires scripts/test_p05_mysql_sink.py real services"]
async fn live_06_update_across_primary_key_ranges_removes_old_key() {
    let source = source().await;
    let sink = sink().await;
    let mut writer = writer_pool(&source).get_conn().await.unwrap();
    let mut target = build_mysql_pool(sink.profile(), 2)
        .unwrap()
        .get_conn()
        .await
        .unwrap();
    for conn in [&mut writer, &mut target] {
        fresh(
            conn,
            "CREATE TABLE move_keys(id BIGINT PRIMARY KEY,v INT NOT NULL) ENGINE=InnoDB",
        )
        .await;
    }
    fresh(&mut writer, "INSERT INTO move_keys VALUES(-1,11),(2,22)").await;
    let limits = Limits {
        shard_rows: 1,
        ..Limits::default()
    };
    let baseline = source
        .snapshot("move_keys", "move", Some("start"), &limits)
        .await
        .unwrap();
    sink.apply(&baseline.handle.handle, SchemaPolicy::Block)
        .await
        .unwrap();
    fresh(&mut writer, "START TRANSACTION").await;
    fresh(&mut writer, "UPDATE move_keys SET id=99, v=33 WHERE id=-1").await;
    fresh(&mut writer, "UPDATE move_keys SET id=-2 WHERE id=2").await;
    fresh(&mut writer, "INSERT INTO move_keys VALUES(2,44)").await;
    fresh(&mut writer, "COMMIT").await;
    let delta = source
        .snapshot("move_keys", "move", Some(&baseline.handle.handle), &limits)
        .await
        .unwrap();
    let result = sink
        .apply(&delta.handle.handle, SchemaPolicy::Block)
        .await
        .unwrap();
    assert_eq!(result["sink"]["seq"], 2);
    let actual: Vec<(i64, i32)> = target
        .query("SELECT id,v FROM move_keys ORDER BY id")
        .await
        .unwrap();
    assert_eq!(actual, vec![(-2, 22), (2, 44), (99, 33)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires scripts/test_p05_mysql_sink.py real services"]
async fn live_01_apply_base_incremental_idempotency_and_order_checks() {
    let source = source().await;
    let sink = sink().await;
    let source_pool = writer_pool(&source);
    let mut source_writer = source_pool.get_conn().await.unwrap();
    fresh(&mut source_writer, "DROP TABLE IF EXISTS orders").await;
    fresh(
        &mut source_writer,
        "CREATE TABLE orders(id INT NOT NULL PRIMARY KEY, note VARCHAR(64) NOT NULL, \
         amount DECIMAL(10,2) NULL) ENGINE=InnoDB",
    )
    .await;
    fresh(
        &mut source_writer,
        "INSERT INTO orders VALUES (1,'one','12.50'),(2,'two',NULL),\
         (3,'three','-0.01'),(4,'four','100')",
    )
    .await;

    let target_pool = build_mysql_pool(sink.profile(), 4).unwrap();
    let mut target = target_pool.get_conn().await.unwrap();
    fresh(&mut target, "DROP TABLE IF EXISTS orders").await;
    fresh(
        &mut target,
        "CREATE TABLE orders(id INT NOT NULL PRIMARY KEY, note VARCHAR(64) NOT NULL, \
         amount DECIMAL(10,2) NULL) ENGINE=InnoDB",
    )
    .await;
    fresh(
        &mut target,
        "INSERT INTO orders VALUES (100,'stale','1.00'),(101,'stale2',NULL)",
    )
    .await;

    let base = source
        .snapshot("orders", "p05-orders-1", None, &Limits::default())
        .await
        .unwrap();
    let applied = sink
        .apply(&base.handle.handle, SchemaPolicy::Block)
        .await
        .unwrap();
    let result = &applied["sink"];
    assert_eq!(result["applied"], true);
    assert_eq!(result["alreadyApplied"], false);
    assert_eq!(result["handle"], base.handle.handle);
    assert_eq!(result["kind"], "base");
    assert_eq!(result["seq"], 1);
    assert_eq!(result["rows"], 4);
    assert_eq!(result["written"], 4);
    assert_eq!(result["deleted"], 2);
    assert_eq!(result["schemaVersion"], 1);
    assert_output(&applied);
    assert_eq!(
        target_orders(&mut target).await,
        vec![
            (1, "one".into(), Some("12.50".into())),
            (2, "two".into(), None),
            (3, "three".into(), Some("-0.01".into())),
            (4, "four".into(), Some("100.00".into())),
        ]
    );
    assert_eq!(
        scalar_i64(
            &mut target,
            "SELECT COUNT(*) FROM _flowra_sink_batches \
             WHERE sink_id='flowra_p05.orders'"
        )
        .await,
        1
    );

    // Replaying an applied handle after a lost commit response is read-only.
    let replay = sink
        .apply(&base.handle.handle, SchemaPolicy::Block)
        .await
        .unwrap();
    assert_eq!(replay["sink"]["applied"], false);
    assert_eq!(replay["sink"]["alreadyApplied"], true);
    assert_eq!(replay["sink"]["seq"], 1);
    assert_eq!(replay["sink"]["written"], 4);
    assert_eq!(
        scalar_i64(
            &mut target,
            "SELECT COUNT(*) FROM _flowra_sink_batches \
             WHERE sink_id='flowra_p05.orders'"
        )
        .await,
        1
    );

    fresh(
        &mut source_writer,
        "INSERT INTO orders VALUES (5,'five','5.50'),(6,'six',NULL)",
    )
    .await;
    fresh(
        &mut source_writer,
        "UPDATE orders SET note='TWO', amount=NULL WHERE id=2",
    )
    .await;
    fresh(&mut source_writer, "DELETE FROM orders WHERE id=1").await;
    let incremental = source
        .snapshot(
            "orders",
            "p05-orders-1",
            Some(&base.handle.handle),
            &Limits::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        incremental.handle.parent.as_deref(),
        Some(base.handle.handle.as_str())
    );
    let accepted = sink
        .apply(&incremental.handle.handle, SchemaPolicy::Block)
        .await
        .unwrap();
    assert_eq!(accepted["sink"]["kind"], "incremental");
    assert_eq!(accepted["sink"]["seq"], 2);
    assert_eq!(accepted["sink"]["applied"], true);
    assert_eq!(accepted["sink"]["rows"], 4);
    assert_eq!(accepted["sink"]["written"], 3);
    assert_eq!(accepted["sink"]["deleted"], 2);
    assert_eq!(
        target_orders(&mut target).await,
        vec![
            (2, "TWO".into(), None),
            (3, "three".into(), Some("-0.01".into())),
            (4, "four".into(), Some("100.00".into())),
            (5, "five".into(), Some("5.50".into())),
            (6, "six".into(), None),
        ]
    );

    let replay = sink
        .apply(&incremental.handle.handle, SchemaPolicy::Block)
        .await
        .unwrap();
    assert_eq!(replay["sink"]["applied"], false);
    assert_eq!(replay["sink"]["alreadyApplied"], true);
    assert_eq!(replay["sink"]["seq"], 2);

    // An old handle is stale; its replay cannot move the ledger backwards.
    let stale = sink
        .apply(&base.handle.handle, SchemaPolicy::Block)
        .await
        .unwrap_err();
    assert_eq!(stale.code, "stale_batch");
    assert_eq!(
        scalar_i64(
            &mut target,
            "SELECT COUNT(*) FROM _flowra_sink_batches \
             WHERE sink_id='flowra_p05.orders'"
        )
        .await,
        2
    );

    // A source branch whose parent was never applied is out of order.
    let other_base = source
        .snapshot("orders", "p05-orders-other", None, &Limits::default())
        .await
        .unwrap();
    fresh(
        &mut source_writer,
        "INSERT INTO orders VALUES (7,'seven','7.00')",
    )
    .await;
    let other_incremental = source
        .snapshot(
            "orders",
            "p05-orders-other",
            Some(&other_base.handle.handle),
            &Limits::default(),
        )
        .await
        .unwrap();
    let out_of_order = sink
        .apply(&other_incremental.handle.handle, SchemaPolicy::Block)
        .await
        .unwrap_err();
    assert_eq!(out_of_order.code, "batch_out_of_order");
    assert!(
        target_orders(&mut target)
            .await
            .iter()
            .all(|row| row.0 != 7)
    );

    // Preview/test are read-only and report the applied ledger head.
    let preview = sink
        .inspect(&incremental.handle.handle, SchemaPolicy::Block)
        .await
        .unwrap();
    assert_eq!(preview["sink"]["batchStatus"], "already_applied");
    assert_eq!(preview["sink"]["schemaStatus"], "in_sync");
    assert_eq!(preview["sink"]["ledger"]["seq"], 2);
    let checked = sink.test(Some("orders")).await.unwrap();
    assert_eq!(checked["sink"]["connected"], true);
    assert_eq!(checked["sink"]["tableExists"], true);
    assert_eq!(checked["sink"]["ledger"]["seq"], 2);
    assert_eq!(
        scalar_i64(
            &mut target,
            "SELECT COUNT(*) FROM _flowra_sink_batches \
             WHERE sink_id='flowra_p05.orders'"
        )
        .await,
        2
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires scripts/test_p05_mysql_sink.py real services"]
async fn live_02_schema_gates_rebase_concurrent_retry_and_tls() {
    let source = source().await;
    let sink = sink().await;
    let source_pool = writer_pool(&source);
    let mut source_writer = source_pool.get_conn().await.unwrap();
    let target_pool = build_mysql_pool(sink.profile(), 4).unwrap();
    let mut target = target_pool.get_conn().await.unwrap();
    for table in ["schema_items", "rebase_items"] {
        fresh(&mut source_writer, &format!("DROP TABLE IF EXISTS {table}")).await;
        fresh(
            &mut source_writer,
            &format!(
                "CREATE TABLE {table}(id INT NOT NULL PRIMARY KEY, note VARCHAR(64) NOT NULL, \
                 amount DECIMAL(10,2) NULL) ENGINE=InnoDB"
            ),
        )
        .await;
        fresh(&mut target, &format!("DROP TABLE IF EXISTS {table}")).await;
        fresh(
            &mut target,
            &format!(
                "CREATE TABLE {table}(id INT NOT NULL PRIMARY KEY, note VARCHAR(64) NOT NULL, \
                 amount DECIMAL(10,2) NULL) ENGINE=InnoDB"
            ),
        )
        .await;
    }
    fresh(
        &mut source_writer,
        "INSERT INTO schema_items VALUES (1,'one','1.00'),(2,'two',NULL),(3,'three','3.30')",
    )
    .await;
    let base = source
        .snapshot("schema_items", "p05-schema-1", None, &Limits::default())
        .await
        .unwrap();
    let applied = sink
        .apply(&base.handle.handle, SchemaPolicy::Block)
        .await
        .unwrap();
    assert_eq!(applied["sink"]["seq"], 1);
    assert_eq!(applied["sink"]["schemaVersion"], 1);

    // Compatible target ADD COLUMN: blocked under block, accepted under additive.
    fresh(
        &mut target,
        "ALTER TABLE schema_items ADD COLUMN memo VARCHAR(16) NULL DEFAULT 'added'",
    )
    .await;
    fresh(
        &mut source_writer,
        "INSERT INTO schema_items VALUES (4,'four','4.40')",
    )
    .await;
    let additive_batch = source
        .snapshot(
            "schema_items",
            "p05-schema-1",
            Some(&base.handle.handle),
            &Limits::default(),
        )
        .await
        .unwrap();
    let blocked = sink
        .apply(&additive_batch.handle.handle, SchemaPolicy::Block)
        .await
        .unwrap_err();
    assert_eq!(blocked.code, "schema_change_blocked");
    assert!(
        blocked
            .message
            .unwrap_or_default()
            .contains("columns_added")
    );
    assert_eq!(target_schema_items(&mut target).await.len(), 3);
    assert_eq!(
        scalar_i64(
            &mut target,
            "SELECT COUNT(*) FROM _flowra_sink_schema \
             WHERE sink_id='flowra_p05.schema_items' AND decision='blocked'"
        )
        .await,
        1
    );
    assert_eq!(
        scalar_i64(
            &mut target,
            "SELECT seq FROM _flowra_sink_state WHERE sink_id='flowra_p05.schema_items'"
        )
        .await,
        1
    );
    let accepted = sink
        .apply(&additive_batch.handle.handle, SchemaPolicy::Additive)
        .await
        .unwrap();
    assert_eq!(accepted["sink"]["seq"], 2);
    assert_eq!(accepted["sink"]["schemaVersion"], 2);
    assert_eq!(target_schema_items(&mut target).await.len(), 4);
    assert_eq!(
        scalar_i64(
            &mut target,
            "SELECT COUNT(*) FROM _flowra_sink_schema \
             WHERE sink_id='flowra_p05.schema_items' AND decision='applied'"
        )
        .await,
        2
    );
    let replay = sink
        .apply(&additive_batch.handle.handle, SchemaPolicy::Additive)
        .await
        .unwrap();
    assert_eq!(replay["sink"]["alreadyApplied"], true);
    assert_eq!(replay["sink"]["schemaVersion"], 2);

    // Dangerous target DROP COLUMN stays blocked even under additive policy;
    // repeating the same blocked snapshot reuses its audit change id.
    fresh(&mut target, "ALTER TABLE schema_items DROP COLUMN memo").await;
    fresh(
        &mut source_writer,
        "INSERT INTO schema_items VALUES (5,'five','5.50')",
    )
    .await;
    let drop_batch = source
        .snapshot(
            "schema_items",
            "p05-schema-1",
            Some(&additive_batch.handle.handle),
            &Limits::default(),
        )
        .await
        .unwrap();
    for _ in 0..2 {
        let blocked = sink
            .apply(&drop_batch.handle.handle, SchemaPolicy::Additive)
            .await
            .unwrap_err();
        assert_eq!(blocked.code, "schema_change_blocked");
        assert!(
            blocked
                .message
                .unwrap_or_default()
                .contains("column_removed")
        );
    }
    assert_eq!(
        scalar_i64(
            &mut target,
            "SELECT COUNT(*) FROM _flowra_sink_schema \
             WHERE sink_id='flowra_p05.schema_items' AND decision='blocked'"
        )
        .await,
        2
    );
    assert_eq!(target_schema_items(&mut target).await.len(), 4);
    assert_eq!(
        scalar_i64(
            &mut target,
            "SELECT seq FROM _flowra_sink_state WHERE sink_id='flowra_p05.schema_items'"
        )
        .await,
        2
    );

    // Rebase establishes a new base snapshot after explicit target repair.
    fresh(
        &mut source_writer,
        "INSERT INTO rebase_items VALUES (1,'one','1.00'),(2,'two',NULL),(3,'three','3.30')",
    )
    .await;
    let first = source
        .snapshot("rebase_items", "p05-rebase-1", None, &Limits::default())
        .await
        .unwrap();
    assert_eq!(
        sink.apply(&first.handle.handle, SchemaPolicy::Block)
            .await
            .unwrap()["sink"]["seq"],
        1
    );
    fresh(&mut target, "DELETE FROM rebase_items WHERE id=2").await;
    fresh(
        &mut target,
        "INSERT INTO rebase_items VALUES (99,'stray',NULL)",
    )
    .await;
    fresh(
        &mut source_writer,
        "INSERT INTO rebase_items VALUES (4,'four','4.40')",
    )
    .await;
    let second = source
        .snapshot("rebase_items", "p05-rebase-2", None, &Limits::default())
        .await
        .unwrap();
    let rebased = sink
        .rebase(&second.handle.handle, SchemaPolicy::Block)
        .await
        .unwrap();
    assert_eq!(rebased["sink"]["kind"], "base");
    assert_eq!(rebased["sink"]["seq"], 2);
    assert_eq!(rebased["sink"]["written"], 4);
    assert_eq!(rebased["sink"]["deleted"], 1);
    assert_eq!(
        target_rebase_items(&mut target).await,
        vec![
            (1, "one".into()),
            (2, "two".into()),
            (3, "three".into()),
            (4, "four".into()),
        ]
    );
    assert_eq!(
        sink.apply(&first.handle.handle, SchemaPolicy::Block)
            .await
            .unwrap_err()
            .code,
        "stale_batch"
    );
    assert_eq!(
        sink.apply(&second.handle.handle, SchemaPolicy::Block)
            .await
            .unwrap()["sink"]["alreadyApplied"],
        true
    );
    assert_eq!(
        sink.rebase(&second.handle.handle, SchemaPolicy::Block)
            .await
            .unwrap()["sink"]["alreadyApplied"],
        true
    );

    fresh(
        &mut source_writer,
        "INSERT INTO rebase_items VALUES (5,'five','5.50')",
    )
    .await;
    let incremental = source
        .snapshot(
            "rebase_items",
            "p05-rebase-2",
            Some(&second.handle.handle),
            &Limits::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        sink.rebase(&incremental.handle.handle, SchemaPolicy::Block)
            .await
            .unwrap_err()
            .code,
        "invalid_batch_handle"
    );

    // Concurrent duplicate submissions serialize on the target lock: exactly
    // one writes the batch and the other observes alreadyApplied.
    let (first_result, second_result) = tokio::join!(
        sink.apply(&incremental.handle.handle, SchemaPolicy::Block),
        sink.apply(&incremental.handle.handle, SchemaPolicy::Block)
    );
    let first_result = first_result.unwrap();
    let second_result = second_result.unwrap();
    let applied_count = [&first_result, &second_result]
        .iter()
        .filter(|result| result["sink"]["applied"] == true)
        .count();
    let replay_count = [&first_result, &second_result]
        .iter()
        .filter(|result| result["sink"]["alreadyApplied"] == true)
        .count();
    assert_eq!((applied_count, replay_count), (1, 1));
    assert_eq!(
        scalar_i64(
            &mut target,
            "SELECT COUNT(*) FROM _flowra_sink_batches \
             WHERE sink_id='flowra_p05.rebase_items'"
        )
        .await,
        3
    );
    assert_eq!(
        target_rebase_items(&mut target).await,
        vec![
            (1, "one".into()),
            (2, "two".into()),
            (3, "three".into()),
            (4, "four".into()),
            (5, "five".into()),
        ]
    );

    // A target profile with the wrong CA must fail the TLS handshake.
    let wrong_ca = load_profile(&require_env("FLOWRA_P05_WRONG_CA_PROFILE")).unwrap();
    let tls_error = MysqlSink::open(wrong_ca).await.unwrap_err();
    assert!(!tls_error.code.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires scripts/test_p05_mysql_sink.py real services"]
async fn live_03_native_sink_frames_are_resident_bounded_and_reject_bad_config() {
    let source = source().await;
    let source_pool = writer_pool(&source);
    let mut writer = source_pool.get_conn().await.unwrap();
    fresh(&mut writer, "DROP TABLE IF EXISTS native_items").await;
    fresh(
        &mut writer,
        "CREATE TABLE native_items(id INT NOT NULL PRIMARY KEY, note VARCHAR(64) NOT NULL) ENGINE=InnoDB",
    )
    .await;
    fresh(
        &mut writer,
        "INSERT INTO native_items VALUES (1,'one'),(2,'two')",
    )
    .await;
    let handle = source
        .snapshot("native_items", "p05-native", None, &Limits::default())
        .await
        .unwrap();
    let target_profile = load_profile(&target_profile_name()).unwrap();
    let target_pool = build_mysql_pool(&target_profile, 4).unwrap();
    let mut target = target_pool.get_conn().await.unwrap();
    fresh(&mut target, "DROP TABLE IF EXISTS native_items").await;
    fresh(
        &mut target,
        "CREATE TABLE native_items(id INT NOT NULL PRIMARY KEY, note VARCHAR(64) NOT NULL) ENGINE=InnoDB",
    )
    .await;

    let mut plugin = Plugin::start();
    let pid = plugin.child.id().unwrap();
    let config = serde_json::json!({"profile": "target", "schema_policy": "block"});
    let (test, size) = plugin
        .request(
            "test",
            config.clone(),
            serde_json::json!({"table":"native_items"}),
        )
        .await;
    assert!(test.ok, "test failed: {:?}", test.error);
    assert!(size <= 8 * 1024);
    assert_eq!(test.result.unwrap()["sink"]["tableExists"], true);

    let (apply, size) = plugin
        .request(
            "apply",
            config.clone(),
            serde_json::json!({"batch": handle.handle.handle}),
        )
        .await;
    assert!(apply.ok, "apply failed: {:?}", apply.error);
    assert!(size <= 8 * 1024, "apply response was {size} bytes");
    let result = apply.result.unwrap();
    assert_eq!(result["sink"]["applied"], true);
    assert_eq!(result["sink"]["seq"], 1);
    assert_eq!(result["sink"]["rows"], 2);

    // The same resident process serves the idempotent replay without restart.
    let (replay, _) = plugin
        .request(
            "apply",
            config.clone(),
            serde_json::json!({"batch": handle.handle.handle}),
        )
        .await;
    assert!(replay.ok, "replay failed: {:?}", replay.error);
    assert_eq!(replay.result.unwrap()["sink"]["alreadyApplied"], true);
    assert_eq!(plugin.child.id().unwrap(), pid);
    assert!(plugin.child.try_wait().unwrap().is_none());

    let (inspect, size) = plugin
        .request(
            "inspect",
            config.clone(),
            serde_json::json!({"batch": handle.handle.handle}),
        )
        .await;
    assert!(inspect.ok, "inspect failed: {:?}", inspect.error);
    assert!(size <= 8 * 1024);
    assert_eq!(
        inspect.result.unwrap()["sink"]["batchStatus"],
        "already_applied"
    );

    for (operation, config, input, expected) in [
        (
            "apply",
            serde_json::json!({"profile":"target","schema_policy":"widen"}),
            serde_json::json!({"batch": handle.handle.handle}),
            "invalid_schema_policy",
        ),
        (
            "apply",
            config.clone(),
            serde_json::json!({"batch": "not-a-handle"}),
            "invalid_batch_handle",
        ),
        (
            "bogus",
            config.clone(),
            serde_json::json!({}),
            "unsupported_operation",
        ),
        (
            "apply",
            serde_json::json!({"profile":"missing","schema_policy":"block"}),
            serde_json::json!({"batch": handle.handle.handle}),
            "profile_not_found",
        ),
    ] {
        let (response, _) = plugin.request(operation, config, input).await;
        assert!(!response.ok);
        assert!(response.result.is_none());
        assert_eq!(response.error.unwrap().code, expected);
    }
    // A bad call must not corrupt the resident connection state.
    let (after_error, _) = plugin
        .request("test", config, serde_json::json!({"table":"native_items"}))
        .await;
    assert!(after_error.ok, "{:?}", after_error.error);
    assert_eq!(after_error.result.unwrap()["sink"]["ledger"]["seq"], 1);

    drop(plugin.child.stdin.take());
    assert!(plugin.child.wait().await.unwrap().success());
    assert_eq!(
        scalar_i64(&mut target, "SELECT COUNT(*) FROM native_items").await,
        2
    );
    assert_eq!(
        scalar_i64(
            &mut target,
            "SELECT COUNT(*) FROM _flowra_sink_batches WHERE sink_id='flowra_p05.native_items'"
        )
        .await,
        1
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires scripts/test_p05_mysql_sink.py real services"]
async fn live_04_ledger_retention_bounds_history_without_losing_head() {
    let source = source().await;
    let sink = sink().await;
    let source_pool = writer_pool(&source);
    let mut writer = source_pool.get_conn().await.unwrap();
    fresh(&mut writer, "DROP TABLE IF EXISTS retention_items").await;
    fresh(
        &mut writer,
        "CREATE TABLE retention_items(id INT NOT NULL PRIMARY KEY, note VARCHAR(32) NOT NULL) ENGINE=InnoDB",
    )
    .await;
    let target_pool = build_mysql_pool(sink.profile(), 4).unwrap();
    let mut target = target_pool.get_conn().await.unwrap();
    fresh(&mut target, "DROP TABLE IF EXISTS retention_items").await;
    fresh(
        &mut target,
        "CREATE TABLE retention_items(id INT NOT NULL PRIMARY KEY, note VARCHAR(32) NOT NULL) ENGINE=InnoDB",
    )
    .await;
    fresh(&mut writer, "INSERT INTO retention_items VALUES (1,'base')").await;
    let mut current = source
        .snapshot("retention_items", "p05-retention", None, &Limits::default())
        .await
        .unwrap();
    let mut applied = sink
        .apply_with_retention(&current.handle.handle, SchemaPolicy::Block, Some(2))
        .await
        .unwrap();
    assert_eq!(applied["sink"]["seq"], 1);
    for id in 2..=5 {
        fresh(
            &mut writer,
            &format!("INSERT INTO retention_items VALUES ({id},'row{id}')"),
        )
        .await;
        current = source
            .snapshot(
                "retention_items",
                "p05-retention",
                Some(&current.handle.handle),
                &Limits::default(),
            )
            .await
            .unwrap();
        applied = sink
            .apply_with_retention(&current.handle.handle, SchemaPolicy::Block, Some(2))
            .await
            .unwrap();
        assert_eq!(applied["sink"]["seq"], id);
    }
    assert_eq!(
        scalar_i64(
            &mut target,
            "SELECT COUNT(*) FROM _flowra_sink_batches \
             WHERE sink_id='flowra_p05.retention_items'"
        )
        .await,
        2
    );
    assert_eq!(
        scalar_i64(
            &mut target,
            "SELECT MIN(seq) FROM _flowra_sink_batches \
             WHERE sink_id='flowra_p05.retention_items'"
        )
        .await,
        4
    );
    assert_eq!(
        scalar_i64(
            &mut target,
            "SELECT seq FROM _flowra_sink_state WHERE sink_id='flowra_p05.retention_items'"
        )
        .await,
        5
    );
    assert_eq!(
        scalar_i64(&mut target, "SELECT COUNT(*) FROM retention_items").await,
        5
    );
    assert_eq!(
        sink.apply(&current.handle.handle, SchemaPolicy::Block)
            .await
            .unwrap()["sink"]["alreadyApplied"],
        true
    );
    assert_eq!(
        sink.apply(&current.handle.handle, SchemaPolicy::Block)
            .await
            .unwrap()["sink"]["seq"],
        5
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires scripts/test_p05_mysql_sink.py real services"]
async fn live_05_target_transactional_generation_fence_orders_old_claims() {
    let source = source().await;
    let sink = sink().await;
    let source_pool = writer_pool(&source);
    let mut source_writer = source_pool.get_conn().await.unwrap();
    let target_pool = build_mysql_pool(sink.profile(), 4).unwrap();
    let mut target = target_pool.get_conn().await.unwrap();
    for conn in [&mut source_writer, &mut target] {
        fresh(conn, "DROP TABLE IF EXISTS fence_items").await;
        fresh(
            conn,
            "CREATE TABLE fence_items(id INT NOT NULL PRIMARY KEY, \
             note VARCHAR(32) NOT NULL) ENGINE=InnoDB",
        )
        .await;
    }
    fresh(
        &mut source_writer,
        "INSERT INTO fence_items VALUES(1,'one')",
    )
    .await;
    let base = source
        .snapshot("fence_items", "p05-fence-1", None, &Limits::default())
        .await
        .unwrap();
    let fence = |attempt| TargetFence {
        sync_id: "p05-fence".into(),
        generation: 1,
        attempt,
    };
    let applied = sink
        .apply_with_fence(
            &base.handle.handle,
            SchemaPolicy::Block,
            None,
            Some(&fence(1)),
        )
        .await
        .unwrap();
    assert_eq!(applied["sink"]["applied"], true);
    assert_eq!(applied["sink"]["seq"], 1);
    assert_eq!(
        scalar_i64(
            &mut target,
            "SELECT attempt FROM _flowra_sink_fences \
             WHERE sink_id='flowra_p05.fence_items' AND sync_id='p05-fence'"
        )
        .await,
        1
    );
    // A newer attempt claims monotonically and can replay the same batch.
    let replayed = sink
        .apply_with_fence(
            &base.handle.handle,
            SchemaPolicy::Block,
            None,
            Some(&fence(2)),
        )
        .await
        .unwrap();
    assert_eq!(replayed["sink"]["alreadyApplied"], true);
    assert_eq!(
        sink.apply_with_fence(
            &base.handle.handle,
            SchemaPolicy::Block,
            None,
            Some(&fence(1)),
        )
        .await
        .unwrap_err()
        .code,
        "stale_generation"
    );
    // Another sync identity cannot take over an existing target fence.
    let foreign = TargetFence {
        sync_id: "other-sync".into(),
        generation: 2,
        attempt: 1,
    };
    let error = sink
        .apply_with_fence(
            &base.handle.handle,
            SchemaPolicy::Block,
            None,
            Some(&foreign),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "sink_fence_owner_mismatch");
    assert_eq!(
        scalar_i64(
            &mut target,
            "SELECT attempt FROM _flowra_sink_fences \
             WHERE sink_id='flowra_p05.fence_items' AND sync_id='p05-fence'"
        )
        .await,
        2
    );

    fresh(
        &mut source_writer,
        "INSERT INTO fence_items VALUES(2,'two')",
    )
    .await;
    let second = source
        .snapshot(
            "fence_items",
            "p05-fence-1",
            Some(&base.handle.handle),
            &Limits::default(),
        )
        .await
        .unwrap();
    // Attempt 1 is already fenced by attempt 2 before the new batch arrives.
    assert_eq!(
        sink.apply_with_fence(
            &second.handle.handle,
            SchemaPolicy::Block,
            None,
            Some(&fence(1)),
        )
        .await
        .unwrap_err()
        .code,
        "stale_generation"
    );
    let applied = sink
        .apply_with_fence(
            &second.handle.handle,
            SchemaPolicy::Block,
            None,
            Some(&fence(2)),
        )
        .await
        .unwrap();
    assert_eq!(applied["sink"]["applied"], true);
    assert_eq!(applied["sink"]["seq"], 2);

    fresh(
        &mut source_writer,
        "INSERT INTO fence_items VALUES(3,'three')",
    )
    .await;
    let third = source
        .snapshot(
            "fence_items",
            "p05-fence-1",
            Some(&second.handle.handle),
            &Limits::default(),
        )
        .await
        .unwrap();
    // After attempt 2 claimed, attempt 1 cannot apply or rebase the next batch.
    for rebase in [false, true] {
        let error = if rebase {
            sink.rebase_with_fence(&third.handle.handle, SchemaPolicy::Block, Some(&fence(1)))
                .await
                .unwrap_err()
        } else {
            sink.apply_with_fence(
                &third.handle.handle,
                SchemaPolicy::Block,
                None,
                Some(&fence(1)),
            )
            .await
            .unwrap_err()
        };
        assert_eq!(error.code, "stale_generation");
    }
    assert_eq!(
        scalar_i64(&mut target, "SELECT COUNT(*) FROM fence_items").await,
        2
    );
    assert_eq!(
        scalar_i64(
            &mut target,
            "SELECT COUNT(*) FROM _flowra_sink_batches \
             WHERE sink_id='flowra_p05.fence_items'"
        )
        .await,
        2
    );
    let applied = sink
        .apply_with_fence(
            &third.handle.handle,
            SchemaPolicy::Block,
            None,
            Some(&fence(3)),
        )
        .await
        .unwrap();
    assert_eq!(applied["sink"]["applied"], true);
    assert_eq!(applied["sink"]["seq"], 3);
    assert_eq!(
        scalar_i64(&mut target, "SELECT COUNT(*) FROM fence_items").await,
        3
    );
    // Replaying an already-applied handle with an old token is still fenced.
    assert_eq!(
        sink.apply_with_fence(
            &third.handle.handle,
            SchemaPolicy::Block,
            None,
            Some(&fence(2)),
        )
        .await
        .unwrap_err()
        .code,
        "stale_generation"
    );
}
