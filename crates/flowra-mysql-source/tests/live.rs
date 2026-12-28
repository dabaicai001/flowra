//! Real-service P04 verification. Run through
//! `scripts/test_p04_mysql_source.py` (MySQL 8 TLS + RustFS + vault).
//! Tests are ignored for normal `cargo test` so no local Docker is assumed.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use flowra_mysql_source::binlog::get_position;
use flowra_mysql_source::profile::ResolvedState;
use flowra_mysql_source::{
    Connector, HANDLE_SCOPE, Limits, RowChange, SnapshotHandle, build_mysql_pool, load_profile,
};
use flowra_native_sdk::{
    API_VERSION as NATIVE_API, NativeRequest, NativeResponse, read_frame, write_frame,
};
use flowra_store::{PgMetadataStore, RecordOrder, RuntimeRecordsStore};
use mysql_async::prelude::*;
use mysql_async::{Conn, Pool};
use serde_json::{Map, Value as Json, json};

fn require_env(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("missing environment variable {name}"))
}

async fn connector() -> Connector {
    let profile = load_profile("flowra").expect("flowra profile");
    Connector::open(profile).await.expect("open connector")
}

fn writer_pool(connector: &Connector) -> Pool {
    build_mysql_pool(connector.profile(), 8).expect("source pool")
}

async fn fresh(conn: &mut Conn, sql: &str) {
    conn.query_drop(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

async fn docker_status(args: &[&str]) -> std::process::Output {
    tokio::process::Command::new("docker")
        .args(args)
        .output()
        .await
        .expect("run docker")
}

async fn docker_exec(container: &str, script: &str) -> std::process::Output {
    docker_status(&["exec", container, "sh", "-c", script]).await
}

async fn handle_record_count(records: &PgMetadataStore) -> usize {
    let mut count = 0_usize;
    let mut offset = 0_u64;
    loop {
        let page = records
            .list_records(
                HANDLE_SCOPE,
                "",
                RecordOrder::OrdinalAscending,
                1000,
                offset,
            )
            .await
            .unwrap();
        if page.is_empty() {
            return count;
        }
        count += page.len();
        offset += page.len() as u64;
    }
}

fn row_by_id(rows: Vec<Map<String, Json>>) -> BTreeMap<i64, Map<String, Json>> {
    let mut output = BTreeMap::new();
    for row in rows {
        let id = row["id"].as_i64().expect("integer id");
        assert!(output.insert(id, row).is_none(), "duplicate key {id}");
    }
    output
}

fn apply_change(rows: &mut BTreeMap<i64, Map<String, Json>>, change: &RowChange) {
    let key = change.primary_key.as_i64().expect("signed key");
    match &change.after {
        Some(after) => {
            assert_eq!(after["id"].as_i64(), Some(key));
            rows.insert(key, after.clone());
        }
        None => {
            let before = change.before.as_ref().expect("delete has before image");
            assert_eq!(before["id"].as_i64(), Some(key));
            assert!(rows.remove(&key).is_some(), "delete of missing key {key}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires scripts/test_p04_mysql_source.py real services"]
async fn live_01_tls_profile_snapshot_consistency_preview_and_quota() {
    let insecure = load_profile("insecure-production").unwrap_err();
    assert_eq!(insecure.code, "mysql_tls_required");

    let wrong = load_profile("wrongca").expect("wrongca profile parses");
    let wrong_pool = build_mysql_pool(&wrong, 2).expect("pool configuration");
    assert!(
        wrong_pool.get_conn().await.is_err(),
        "server certificate signed by a different CA must be rejected"
    );
    drop(wrong_pool);
    assert!(
        Connector::open(wrong).await.is_err(),
        "connector must not open with an untrusted server certificate"
    );

    let connector = connector().await;
    let pool = writer_pool(&connector);
    {
        let mut conn = pool.get_conn().await.unwrap();
        fresh(&mut conn, "DROP TABLE IF EXISTS accounts").await;
        fresh(
            &mut conn,
            "CREATE TABLE accounts(id BIGINT NOT NULL PRIMARY KEY, balance BIGINT NOT NULL, note VARCHAR(64) NOT NULL) ENGINE=InnoDB",
        )
        .await;
        let ids: Vec<u64> = (1..=20_000).collect();
        for chunk in ids.chunks(500) {
            let values = chunk
                .iter()
                .map(|id| format!("({id},100,'account-{id}')"))
                .collect::<Vec<_>>()
                .join(",");
            fresh(
                &mut conn,
                &format!("INSERT INTO accounts(id,balance,note) VALUES {values}"),
            )
            .await;
        }
    }

    let stop = Arc::new(AtomicBool::new(false));
    let writer_stop = stop.clone();
    let writer_pool = pool.clone();
    let writer = tokio::spawn(async move {
        let mut conn = writer_pool.get_conn().await.unwrap();
        let mut iterations = 0_u64;
        while !writer_stop.load(Ordering::Relaxed) {
            let from = (iterations.wrapping_mul(37) % 20_000 + 1) as i64;
            let to = (iterations.wrapping_mul(91 + 7) % 20_000 + 1) as i64;
            if from != to {
                conn.query_drop("START TRANSACTION").await.unwrap();
                conn.exec_drop("UPDATE accounts SET balance=balance-1 WHERE id=?", (from,))
                    .await
                    .unwrap();
                conn.exec_drop("UPDATE accounts SET balance=balance+1 WHERE id=?", (to,))
                    .await
                    .unwrap();
                conn.query_drop("COMMIT").await.unwrap();
            }
            iterations += 1;
        }
        iterations
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    let limits = Limits {
        shard_rows: 137,
        max_shards: 4096,
        parallelism: 4,
        batch_bytes: 4096,
        binlog_batch_bytes: 1024,
        binlog_batch_changes: 100,
        ..Limits::default()
    };
    let snapshot = connector
        .snapshot("accounts", "live-consistent-1", None, &limits)
        .await
        .expect("consistent snapshot");
    stop.store(true, Ordering::Relaxed);
    let writer_iterations = writer.await.unwrap();
    assert!(
        writer_iterations > 0,
        "concurrent writer must have committed transactions"
    );
    assert_eq!(snapshot.handle.shard_count, 146);
    assert_eq!(snapshot.handle.shards.len(), 146);
    let mut chunks = 0;
    for (index, shard) in snapshot.handle.shards.iter().enumerate() {
        assert_eq!(shard.index, index as u32);
        assert!(!shard.chunks.is_empty());
        chunks += shard.chunks.len();
        for chunk in &shard.chunks {
            assert_eq!(chunk.digest.len(), 64);
            assert!(chunk.bytes > 0 && chunk.rows > 0);
        }
    }
    assert!(
        chunks > 146,
        "small object target must split rows into multiple chunks"
    );
    let rows = connector
        .snapshot_rows(&snapshot.handle)
        .await
        .expect("read shared snapshot objects");
    let by_id = row_by_id(rows);
    assert_eq!(
        by_id.len(),
        20_000,
        "writer transfers must not add or delete rows"
    );
    let sum: i64 = by_id
        .values()
        .map(|row| row["balance"].as_i64().unwrap())
        .sum();
    assert_eq!(
        sum, 2_000_000,
        "two-row transfer transactions must be atomic in the snapshot"
    );
    for (id, row) in &by_id {
        assert_eq!(row["note"], format!("account-{id}"));
    }
    let _ = &snapshot.handle.schema;

    let preview = connector
        .preview("accounts", 20, None, &limits)
        .await
        .expect("preview page 1");
    assert_eq!(preview["records"].as_array().unwrap().len(), 20);
    assert_eq!(preview["done"], false);
    assert_eq!(preview["next"], "20");
    let preview2 = connector
        .preview("accounts", 20, Some("20"), &limits)
        .await
        .expect("preview page 2");
    let first = preview["records"].as_array().unwrap();
    let second = preview2["records"].as_array().unwrap();
    assert_eq!(first[0]["id"], 1);
    assert_eq!(second[0]["id"], 21);
    assert_eq!(preview2["next"], "40");

    let mut quota = limits.clone();
    quota.snapshot_max_rows = 100;
    let failure = connector
        .snapshot("accounts", "live-quota-1", None, &quota)
        .await
        .unwrap_err();
    assert_eq!(failure.code, "snapshot_quota_exceeded");
    let mut shard_quota = limits.clone();
    shard_quota.max_shards = 2;
    let failure = connector
        .snapshot("accounts", "live-shards-1", None, &shard_quota)
        .await
        .unwrap_err();
    assert_eq!(failure.code, "too_many_shards");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires scripts/test_p04_mysql_source.py real services"]
async fn live_02_native_v1_plugin_reuses_connector_and_vault_profile() {
    let connector = connector().await;
    let pool = writer_pool(&connector);
    {
        let mut conn = pool.get_conn().await.unwrap();
        fresh(&mut conn, "DROP TABLE IF EXISTS native_items").await;
        fresh(
            &mut conn,
            "CREATE TABLE native_items(id INT NOT NULL PRIMARY KEY, name VARCHAR(32) NOT NULL) ENGINE=InnoDB",
        )
        .await;
        fresh(
            &mut conn,
            "INSERT INTO native_items(id,name) VALUES (1,'a'),(2,'b'),(3,'c'),(4,'d'),(5,'e')",
        )
        .await;
    }
    let plugin = require_env("FLOWRA_P04_PLUGIN_BIN");
    let environment: Vec<(String, String)> = [
        "FLOWRA_NATIVE_PROFILES",
        "FLOWRA_VAULT",
        "FLOWRA_VAULT_KEY_FILE",
    ]
    .iter()
    .map(|name| (name.to_string(), require_env(name)))
    .collect();
    let results = tokio::task::spawn_blocking(move || -> Result<Vec<Json>, String> {
        let mut child = std::process::Command::new(&plugin)
            .env_clear()
            .envs(environment)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .spawn()
            .map_err(|error| format!("spawn plugin: {error}"))?;
        let mut stdin = child.stdin.take().unwrap();
        let mut stdout = child.stdout.take().unwrap();
        let mut results = Vec::new();
        let requests = [
            NativeRequest {
                api_version: NATIVE_API.into(),
                id: 1,
                operation: "discover".into(),
                config: json!({"profile":"flowra","table":"native_items","cdc":"","follow_seconds":0}),
                input: json!({}),
            },
            NativeRequest {
                api_version: NATIVE_API.into(),
                id: 2,
                operation: "read".into(),
                config: json!({"profile":"flowra","table":"native_items"}),
                input: json!({"limit":2}),
            },
            NativeRequest {
                api_version: NATIVE_API.into(),
                id: 3,
                operation: "snapshot".into(),
                config: json!({"profile":"flowra","table":"native_items","cdc":"","follow_seconds":0}),
                input: json!({"snapshotId":"native-v1-test"}),
            },
        ];
        for request in requests {
            let payload = serde_json::to_vec(&request).map_err(|error| error.to_string())?;
            write_frame(&mut stdin, &payload).map_err(|error| format!("write: {}", error.code))?;
            let response = read_frame(&mut stdout)
                .map_err(|error| format!("read: {}", error.code))?
                .ok_or_else(|| "plugin closed stdout".to_owned())?;
            let response: NativeResponse =
                serde_json::from_slice(&response).map_err(|error| error.to_string())?;
            if response.id != request.id || response.api_version != NATIVE_API || !response.ok {
                return Err(format!("unexpected native response: {response:?}"));
            }
            results.push(response.result.unwrap_or(Json::Null));
        }
        drop(stdin);
        let status = child.wait().map_err(|error| error.to_string())?;
        if !status.success() {
            return Err(format!("plugin exited with {status}"));
        }
        Ok(results)
    })
    .await
    .unwrap()
    .expect("native plugin exchange");
    assert_eq!(results[0]["schema"][0]["name"], "id");
    assert_eq!(results[1]["records"].as_array().unwrap().len(), 2);
    assert_eq!(results[1]["records"][1]["name"], "b");
    assert_eq!(results[1]["next"], "2");
    let handle = results[2]["snapshot"]["handle"].as_str().unwrap();
    let stored = connector
        .store()
        .get_handle(handle)
        .await
        .expect("durable plugin handle");
    assert_eq!(stored.table, "native_items");
    assert_eq!(stored.row_count, 5);
    let rows = connector.snapshot_rows(&stored).await.unwrap();
    assert_eq!(rows.len(), 5);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires scripts/test_p04_mysql_source.py real services"]
async fn live_03_active_binlog_readers_preserve_every_commit() {
    const N: usize = 600;
    let source = connector().await;
    let pool = writer_pool(&source);
    let mut writer = pool.get_conn().await.unwrap();
    fresh(
        &mut writer,
        "CREATE TABLE active_log(id BIGINT PRIMARY KEY, label VARCHAR(64) NOT NULL) ENGINE=InnoDB",
    )
    .await;
    fresh(&mut writer, "INSERT INTO active_log VALUES(17,'change0')").await;
    let initial = source
        .snapshot("active_log", "active", Some("start"), &Limits::default())
        .await
        .unwrap()
        .handle;
    let mut readers = Vec::new();
    for _ in 0..4 {
        let mut parent = initial.clone();
        let reader = connector().await;
        readers.push(tokio::spawn(async move {
            let mut seen = 0;
            while seen < N {
                let step = reader
                    .snapshot(
                        "active_log",
                        "active",
                        Some(&parent.handle),
                        &Limits::default(),
                    )
                    .await
                    .unwrap()
                    .handle;
                assert_eq!(step.parent.as_ref(), Some(&parent.handle));
                let changes = reader.change_rows(&step).await.unwrap();
                assert_eq!(step.transactions.len(), changes.len());
                for row in changes {
                    assert_eq!(row.before.unwrap()["label"], format!("change{seen}"));
                    seen += 1;
                    assert_eq!(row.after.unwrap()["label"], format!("change{seen}"));
                }
                parent = step;
            }
            assert_eq!(seen, N);
            parent.position
        }));
    }
    for n in 1..=N {
        fresh(
            &mut writer,
            &format!("UPDATE active_log SET label='change{n}' WHERE id=17"),
        )
        .await;
        tokio::time::sleep(Duration::from_millis(6)).await;
    }
    let high = get_position(&mut writer).await.unwrap();
    for reader in readers {
        let position = tokio::time::timeout(Duration::from_secs(30), reader)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(position.file, high.file);
        assert_eq!(position.offset, high.offset);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires scripts/test_p04_mysql_source.py real services"]
async fn live_03_large_update_during_poll_preserves_every_boundary() {
    let source = connector().await;
    let pool = writer_pool(&source);
    let mut writer = pool.get_conn().await.unwrap();
    fresh(
        &mut writer,
        "CREATE TABLE poll_large(id INT PRIMARY KEY, label INT NOT NULL) ENGINE=InnoDB",
    )
    .await;
    let digits = "(SELECT 0 AS n UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9)";
    fresh(&mut writer,&format!("INSERT INTO poll_large SELECT a.n+10*b.n+100*c.n+1000*d.n,0 FROM {digits} a CROSS JOIN {digits} b CROSS JOIN {digits} c CROSS JOIN {digits} d")).await;
    let limits = Limits {
        binlog_batch_changes: 10000,
        batch_bytes: 128 * 1024,
        ..Default::default()
    };
    let mut parent = source
        .snapshot("poll_large", "poll", Some("start"), &limits)
        .await
        .unwrap()
        .handle;
    for n in 1..=12 {
        let sql = format!("UPDATE poll_large SET label={n}");
        let ((), mut step) = tokio::join!(
            fresh(&mut writer, &sql),
            source.snapshot("poll_large", "poll", Some(&parent.handle), &limits)
        );
        let high = get_position(&mut writer).await.unwrap();
        if step.as_ref().is_ok_and(|r| r.handle.changes == 0) {
            step = source
                .snapshot("poll_large", "poll", Some(&parent.handle), &limits)
                .await;
        }
        let next = step
            .unwrap_or_else(|err| {
                panic!(
                    "round {n}, low {}, high {}: {err:?}",
                    parent.position.offset, high.offset
                )
            })
            .handle;
        assert_eq!(next.transactions.len(), 1);
        assert_eq!(next.position.offset, high.offset);
        assert_eq!(next.position.file, high.file);
        assert_eq!(next.changes, 10000);
        let rows = source.change_rows(&next).await.unwrap();
        assert_eq!(rows.len(), 10000);
        for (id, row) in rows.into_iter().enumerate() {
            let before = row.before.unwrap();
            let after = row.after.unwrap();
            assert_eq!(before["id"], id);
            assert_eq!(after["id"], id);
            assert_eq!(before["label"], n - 1);
            assert_eq!(after["label"], n);
        }
        parent = next;
    }
}

#[allow(clippy::too_many_arguments)]
async fn replay_until<F>(
    connector: &Connector,
    connector_pool: &Pool,
    table: &str,
    snapshot_id: &str,
    start: SnapshotHandle,
    high: flowra_mysql_source::BinlogPosition,
    limits: &Limits,
    mut on_handle: F,
) -> (SnapshotHandle, Vec<RowChange>, Vec<SnapshotHandle>)
where
    F: FnMut(&SnapshotHandle, &[RowChange]),
{
    let mut current = start;
    let mut changes = Vec::new();
    let mut handles = Vec::new();
    let mut control = connector_pool.get_conn().await.unwrap();
    for _ in 0..2048 {
        let position = get_position(&mut control).await.unwrap();
        if current.position.file == position.file && current.position.offset == position.offset {
            break;
        }
        let step = connector
            .snapshot(table, snapshot_id, Some(&current.handle), limits)
            .await
            .unwrap_or_else(|error| panic!("incremental step failed: {error:?}"));
        assert_eq!(step.handle.parent.as_deref(), Some(current.handle.as_str()));
        assert_eq!(
            step.handle
                .transactions
                .iter()
                .map(|t| t.changes)
                .sum::<u64>(),
            step.handle.changes
        );
        let step_changes = connector.change_rows(&step.handle).await.unwrap();
        assert_eq!(step_changes.len() as u64, step.handle.changes);
        let before = (&current.position.file, current.position.offset);
        let after = (&step.handle.position.file, step.handle.position.offset);
        assert!(
            after > before,
            "incremental batch must advance position: {before:?} -> {after:?}"
        );
        on_handle(&step.handle, &step_changes);
        changes.extend(step_changes);
        handles.push(step.handle.clone());
        current = step.handle;
    }
    let position = get_position(&mut control).await.unwrap();
    assert_eq!(
        current.position.file, position.file,
        "cursor must reach requested high"
    );
    assert_eq!(
        current.position.offset, position.offset,
        "cursor must reach requested high"
    );
    if !high.file.is_empty() {
        assert_eq!(position.file, high.file);
        assert_eq!(position.offset, high.offset);
    }
    (current, changes, handles)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires scripts/test_p04_mysql_source.py real services"]
async fn live_03_binlog_transactions_batches_gtid_quota_ddl_and_gap() {
    let connector = connector().await;
    let pool = writer_pool(&connector);
    {
        let mut conn = pool.get_conn().await.unwrap();
        fresh(&mut conn, "DROP TABLE IF EXISTS items").await;
        fresh(
            &mut conn,
            "CREATE TABLE items(id INT NOT NULL PRIMARY KEY, name LONGTEXT NOT NULL, qty INT NOT NULL, amount DECIMAL(12,2) NOT NULL, updated_at DATETIME NOT NULL) ENGINE=InnoDB",
        )
        .await;
        let values = (1..=100)
            .map(|id| {
                format!(
                    "({id},'item-{id}',{id},'{}.50','2026-12-24 10:00:00')",
                    id * 2
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        fresh(
            &mut conn,
            &format!("INSERT INTO items(id,name,qty,amount,updated_at) VALUES {values}"),
        )
        .await;
    }
    let small = Limits {
        shard_rows: 13,
        max_shards: 128,
        parallelism: 3,
        batch_bytes: 2048,
        binlog_batch_bytes: 1024,
        binlog_batch_changes: 5,
        max_row_bytes: 1024 * 1024,
        ..Limits::default()
    };
    let start = connector
        .snapshot("items", "cdc-live-1", Some("start"), &small)
        .await
        .expect("snapshot + change baseline");
    assert_eq!(start.handle.row_count, 100);
    let mut rows = row_by_id(connector.snapshot_rows(&start.handle).await.unwrap());
    for change in connector.change_rows(&start.handle).await.unwrap() {
        apply_change(&mut rows, &change);
    }
    assert_eq!(rows.len(), 100);

    let mut writer = pool.get_conn().await.unwrap();
    // tx1: multi-row insert; tx2: multi-row update; tx3: delete; tx4: enough
    // changes to cross multiple configured batch targets while staying atomic.
    let inserted = (101..=110)
        .map(|id| {
            format!(
                "({id},'new-{id}',{id},'{}.25','2026-12-24 11:00:00')",
                id * 3
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    fresh(
        &mut writer,
        &format!("INSERT INTO items(id,name,qty,amount,updated_at) VALUES {inserted}"),
    )
    .await;
    fresh(
        &mut writer,
        "UPDATE items SET qty=qty+5, amount=amount+1.00, updated_at='2026-12-24 11:01:00' WHERE id IN (2,40,99)",
    )
    .await;
    fresh(&mut writer, "DELETE FROM items WHERE id IN (5,90)").await;
    for id in 200..260 {
        fresh(
            &mut writer,
            &format!(
                "INSERT INTO items(id,name,qty,amount,updated_at) VALUES ({id},'batch-{id}',{id},'1.00','2026-12-24 11:02:00')"
            ),
        )
        .await;
    }
    let high = get_position(&mut writer).await.unwrap();
    assert_eq!(
        writer
            .query_first::<u64, _>("SELECT @@GLOBAL.gtid_mode = 'ON'")
            .await
            .unwrap(),
        Some(1)
    );
    let (current, all_changes, handles) = replay_until(
        &connector,
        &pool,
        "items",
        "cdc-live-1",
        start.handle.clone(),
        high,
        &small,
        |_, _| {},
    )
    .await;
    assert!(
        handles.len() >= 2,
        "small targets must split committed transactions across handles"
    );
    for change in &all_changes {
        apply_change(&mut rows, change);
    }
    let gtid_count = handles
        .iter()
        .flat_map(|handle| handle.transactions.iter())
        .filter(|transaction| transaction.gtid.is_some())
        .count();
    assert!(
        gtid_count > 0,
        "GTIDs must be captured from gtid_mode=ON binlogs"
    );
    assert_eq!(all_changes.len(), 10 + 3 + 2 + 60);

    let fresh_handle = connector
        .snapshot("items", "cdc-fresh-1", None, &Limits::default())
        .await
        .unwrap();
    let fresh_rows = row_by_id(connector.snapshot_rows(&fresh_handle.handle).await.unwrap());
    assert_eq!(fresh_rows.len(), rows.len());
    for (id, expected) in &fresh_rows {
        assert_eq!(
            rows.get(id),
            Some(expected),
            "key {id} differs after replay"
        );
    }

    // One large transaction: stream its changes through many objects and keep
    // the whole transaction in a single batch even when it exceeds targets.
    let payload = "p".repeat(2048);
    fresh(&mut writer, "START TRANSACTION").await;
    for id in 1000..1100 {
        fresh(
            &mut writer,
            &format!(
                "INSERT INTO items(id,name,qty,amount,updated_at) VALUES ({id},'{payload}',{id},'0.00','2026-12-24 11:03:00')"
            ),
        )
        .await;
    }
    fresh(&mut writer, "COMMIT").await;
    let high2 = get_position(&mut writer).await.unwrap();
    let mut big_tx_chunks = 0_usize;
    let mut big_tx_seen = false;
    let (current, all_changes2, _) = replay_until(
        &connector,
        &pool,
        "items",
        "cdc-live-1",
        current.clone(),
        high2,
        &small,
        |handle, changes| {
            if let Some(tx) = handle.transactions.iter().find(|tx| tx.changes == 100) {
                big_tx_seen = true;
                big_tx_chunks = handle.change_chunks.len();
                assert_eq!(changes.len() as u64, tx.changes.max(100));
            }
        },
    )
    .await;
    assert!(
        big_tx_seen,
        "large transaction must be exposed as one committed transaction"
    );
    assert!(
        big_tx_chunks >= 50,
        "large transaction must stream through many bounded objects"
    );
    for change in &all_changes2 {
        apply_change(&mut rows, change);
    }
    let fresh_handle = connector
        .snapshot("items", "cdc-fresh-2", None, &Limits::default())
        .await
        .unwrap();
    let fresh_rows = row_by_id(connector.snapshot_rows(&fresh_handle.handle).await.unwrap());
    assert_eq!(fresh_rows.len(), rows.len());
    assert_eq!(fresh_rows, rows);

    // Explicit quota failure keeps the parent handle unchanged and retryable.
    fresh(&mut writer, "INSERT INTO items(id,name,qty,amount,updated_at) VALUES (9001,'q1',1,'1.00','2026-12-24 12:00:00'),(9002,'q2',2,'2.00','2026-12-24 12:00:00')").await;
    let mut quota = small.clone();
    quota.max_transaction_changes = 1;
    let failure = connector
        .snapshot("items", "cdc-live-1", Some(&current.handle), &quota)
        .await
        .unwrap_err();
    assert_eq!(failure.code, "binlog_transaction_quota_exceeded");
    assert!(connector.store().get_handle(&current.handle).await.is_ok());
    let retry = connector
        .snapshot("items", "cdc-live-1", Some(&current.handle), &small)
        .await
        .expect("retry after raising quota");
    let retry_changes = connector.change_rows(&retry.handle).await.unwrap();
    assert_eq!(retry_changes.len(), 2);

    // Unrelated DDL is tracked without blocking; tracked table DDL fails
    // explicitly and leaves the cursor intact for operator action.
    fresh(&mut writer, "CREATE TABLE unrelated(x INT)").await;
    let unrelated = connector
        .snapshot(
            "items",
            "cdc-live-1",
            Some(&retry.handle.handle),
            &Limits::default(),
        )
        .await
        .expect("unrelated DDL is harmless");
    assert_eq!(unrelated.handle.ddl.len(), 1);
    assert!(!unrelated.handle.ddl[0].affected_tracked_table);
    fresh(
        &mut writer,
        "ALTER TABLE items ADD COLUMN extra INT NULL DEFAULT 0",
    )
    .await;
    let changed = connector
        .snapshot(
            "items",
            "cdc-live-1",
            Some(&unrelated.handle.handle),
            &Limits::default(),
        )
        .await
        .unwrap_err();
    assert_eq!(changed.code, "schema_changed");
    assert!(
        connector
            .store()
            .get_handle(&unrelated.handle.handle)
            .await
            .is_ok()
    );

    // Purged logs: a cursor whose next needed file is gone must fail, never
    // skip ahead to the latest master position.
    fresh(&mut writer, "DROP TABLE IF EXISTS gap_items").await;
    fresh(
        &mut writer,
        "CREATE TABLE gap_items(id INT NOT NULL PRIMARY KEY, v INT NOT NULL) ENGINE=InnoDB",
    )
    .await;
    fresh(
        &mut writer,
        "INSERT INTO gap_items(id,v) VALUES (1,10),(2,20)",
    )
    .await;
    let gap_start = connector
        .snapshot("gap_items", "gap-live-1", Some("start"), &Limits::default())
        .await
        .expect("gap baseline");
    fresh(&mut writer, "INSERT INTO gap_items(id,v) VALUES (3,30)").await;
    fresh(&mut writer, "FLUSH BINARY LOGS").await;
    let latest = get_position(&mut writer).await.unwrap().file;
    fresh(&mut writer, &format!("PURGE BINARY LOGS TO '{latest}'")).await;
    let gap = connector
        .snapshot(
            "gap_items",
            "gap-live-1",
            Some(&gap_start.handle.handle),
            &Limits::default(),
        )
        .await
        .unwrap_err();
    assert_eq!(gap.code, "binlog_gap");
    assert_eq!(gap.message.as_deref(), Some("file_missing"));
    assert!(
        connector
            .store()
            .get_handle(&gap_start.handle.handle)
            .await
            .is_ok()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires scripts/test_p04_mysql_source.py real services"]
async fn live_04_blocked_snapshot_does_not_publish_or_kill_the_reader() {
    let source = connector().await;
    let ResolvedState::Postgres(pg) = &source.profile().state else {
        unreachable!()
    };
    let records = PgMetadataStore::connect(pg).await.unwrap();
    let before = handle_record_count(&records).await;
    let pool = writer_pool(&source);
    let mut conn = pool.get_conn().await.unwrap();
    fresh(&mut conn, "DROP TABLE IF EXISTS lock_probe").await;
    fresh(
        &mut conn,
        "CREATE TABLE lock_probe(id BIGINT UNSIGNED PRIMARY KEY) ENGINE=InnoDB",
    )
    .await;
    fresh(
        &mut conn,
        "INSERT INTO lock_probe VALUES(18446744073709551615)",
    )
    .await;
    let mut reader = pool.get_conn().await.unwrap();
    let id = reader.id();
    let task = tokio::spawn(async move {
        reader
            .query_first::<u64, _>("SELECT SLEEP(8) FROM lock_probe")
            .await
            .unwrap()
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while conn.exec_first::<u64,_,_>("SELECT COUNT(*) FROM information_schema.processlist WHERE ID=? AND STATE='User sleep'",(id,)).await.unwrap() != Some(1) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }).await.expect("concurrent reader did not start");
    let limits = Limits::default();
    let error = source
        .snapshot("lock_probe", "probe", None, &limits)
        .await
        .unwrap_err();
    assert_eq!(error.code, "snapshot_lock_timeout");
    assert_eq!(handle_record_count(&records).await, before);
    assert_eq!(task.await.unwrap(), Some(0));
    let result = source
        .snapshot("lock_probe", "probe", None, &limits)
        .await
        .unwrap();
    let rows = source.snapshot_rows(&result.handle).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["id"], u64::MAX);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires scripts/test_p04_mysql_source.py real services"]
async fn live_04_large_snapshot_kill_restart_and_128mib_streaming() {
    let connector = connector().await;
    let pool = writer_pool(&connector);
    {
        let mut conn = pool.get_conn().await.unwrap();
        fresh(&mut conn, "DROP TABLE IF EXISTS big_snapshot").await;
        fresh(
            &mut conn,
            "CREATE TABLE big_snapshot(id INT NOT NULL PRIMARY KEY, payload LONGTEXT NOT NULL) ENGINE=InnoDB",
        )
        .await;
        let digits = "(SELECT 0 d UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9)";
        fresh(
            &mut conn,
            &format!(
                "INSERT INTO big_snapshot(id,payload) \
                 SELECT n, REPEAT('x',131072) FROM (\
                   SELECT a.d+10*b.d+100*c.d+1000*d.d AS n \
                   FROM {digits} a CROSS JOIN {digits} b CROSS JOIN {digits} c CROSS JOIN {digits} d\
                 ) t WHERE n < 1024"
            ),
        )
        .await;
        let counts: (u64, u64) = conn
            .query_first("SELECT COUNT(*), SUM(LENGTH(payload)) FROM big_snapshot")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            counts,
            (1024, 134_217_728),
            "fixture must be exactly 128 MiB"
        );
    }

    // Wait for the deterministic first 4 MiB-target object (31 rows plus
    // JSON framing) so a slow startup cannot count as an interrupted upload.
    let mut first = Vec::new();
    let payload = "x".repeat(131_072);
    for id in 0..31 {
        serde_json::to_writer(&mut first, &json!({"id":id,"payload":payload})).unwrap();
        first.push(b'\n');
    }
    let digest = flowra_store::sha256_hex(&first);
    let objects = connector.store().objects();
    let kind = flowra_store::ObjectKind::Snapshot;
    assert!(objects.head(kind, &digest).await.unwrap().is_none());
    let mut writer = pool.get_conn().await.unwrap();
    let cli = require_env("FLOWRA_P04_CLI_BIN");
    let mut child = tokio::process::Command::new(cli)
        .args(["snapshot", "flowra", "big_snapshot", "snap-killed"])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn snapshot helper");
    tokio::time::timeout(Duration::from_secs(60), async {
        while objects.head(kind, &digest).await.unwrap().is_none() {
            assert!(
                child.try_wait().unwrap().is_none(),
                "helper exited before upload"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("first snapshot object not uploaded");
    fresh(&mut writer, "START TRANSACTION").await;
    fresh(&mut writer, "DELETE FROM big_snapshot WHERE id=0").await;
    fresh(
        &mut writer,
        "UPDATE big_snapshot SET payload=REPEAT('y',131072) WHERE id=1",
    )
    .await;
    fresh(
        &mut writer,
        "INSERT INTO big_snapshot VALUES (1024,REPEAT('z',131072))",
    )
    .await;
    fresh(&mut writer, "COMMIT").await;
    child
        .start_kill()
        .expect("interrupt snapshot after first upload");
    let status = child.wait().await.expect("wait killed snapshot");
    assert!(!status.success());
    #[cfg(unix)]
    assert_eq!(
        std::os::unix::process::ExitStatusExt::signal(&status),
        Some(9)
    );
    eprintln!("killed snapshot helper status: {status}");

    let limits = Limits {
        shard_rows: 128,
        max_shards: 64,
        parallelism: 4,
        batch_bytes: 4 * 1024 * 1024,
        ..Limits::default()
    };
    let snapshot = connector
        .snapshot("big_snapshot", "snap-big-restart", None, &limits)
        .await
        .expect("restarted 128 MiB snapshot");
    assert_eq!(snapshot.handle.row_count, 1024);
    assert_eq!(snapshot.handle.shard_count, 8);
    let total_chunks: usize = snapshot
        .handle
        .shards
        .iter()
        .map(|shard| shard.chunks.len())
        .sum();
    assert!(
        total_chunks >= 32,
        "128 MiB / 4 MiB target must stream through >=32 objects"
    );
    let rows = connector
        .snapshot_rows(&snapshot.handle)
        .await
        .expect("read 128 MiB back");
    assert_eq!(rows.len(), 1024);
    let mut total_payload = 0_u64;
    let mut seen = BTreeMap::new();
    for (index, row) in rows.into_iter().enumerate() {
        let id = row["id"].as_u64().unwrap();
        assert_eq!(id, index as u64 + 1);
        let payload = row["payload"].as_str().unwrap();
        assert_eq!(payload.len(), 131_072);
        let expected = match id {
            1 => b'y',
            1024 => b'z',
            _ => b'x',
        };
        assert!(payload.bytes().all(|byte| byte == expected));
        total_payload += payload.len() as u64;
        seen.insert(id, payload.len());
    }
    assert_eq!(seen.len(), 1024);
    assert_eq!(total_payload, 134_217_728);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires scripts/test_p04_mysql_source.py real services"]
async fn live_05_heavy_million_rows_and_256mib_transaction() {
    let connector = connector().await;
    let pool = writer_pool(&connector);
    let digits = "(SELECT 0 d UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9)";
    {
        let mut conn = pool.get_conn().await.unwrap();
        fresh(&mut conn, "DROP TABLE IF EXISTS million_rows").await;
        fresh(
            &mut conn,
            "CREATE TABLE million_rows(id INT NOT NULL PRIMARY KEY, name VARCHAR(32) NOT NULL, note VARCHAR(144) NOT NULL) ENGINE=InnoDB",
        )
        .await;
        fresh(
            &mut conn,
            &format!(
                "INSERT INTO million_rows(id,name,note) \
                 SELECT n, CONCAT('n-',n), REPEAT('z',144) FROM (\
                   SELECT a.d+10*b.d+100*c.d+1000*d.d+10000*e.d+100000*f.d AS n \
                   FROM {digits} a CROSS JOIN {digits} b CROSS JOIN {digits} c \
                   CROSS JOIN {digits} d CROSS JOIN {digits} e CROSS JOIN {digits} f\
                 ) t WHERE n < 1000000"
            ),
        )
        .await;
        fresh(
            &mut conn,
            "INSERT INTO million_rows VALUES (1000000,'n-1000000',REPEAT('z',144))",
        )
        .await;
    }
    let limits = Limits {
        shard_rows: 1000,
        max_shards: 4096,
        parallelism: 8,
        batch_bytes: 4 * 1024 * 1024,
        ..Limits::default()
    };
    let started = std::time::Instant::now();
    let snapshot = connector
        .snapshot("million_rows", "million-1", None, &limits)
        .await
        .expect("one million row snapshot");
    eprintln!(
        "million-row snapshot: {} rows, {} shards in {:?}",
        snapshot.handle.row_count,
        snapshot.handle.shard_count,
        started.elapsed()
    );
    assert_eq!(snapshot.handle.row_count, 1_000_001);
    assert_eq!(snapshot.handle.shard_count, 1001);
    assert!(snapshot.handle.shards.iter().map(|s| s.bytes).sum::<u64>() > 128 * 1024 * 1024);
    assert_eq!(
        snapshot
            .handle
            .shards
            .iter()
            .map(|shard| shard.rows)
            .sum::<u64>(),
        1_000_001
    );
    // Decode one shard at a time and verify order and contents across boundaries.
    let mut decoded = 0_u64;
    let note = "z".repeat(144);
    let mut page = snapshot.handle.clone();
    for shard in &snapshot.handle.shards {
        page.shards = vec![shard.clone()];
        for row in connector.snapshot_rows(&page).await.unwrap() {
            assert_eq!(row["id"], decoded);
            assert_eq!(row["name"], format!("n-{decoded}"));
            assert_eq!(row["note"], note);
            decoded += 1;
        }
    }
    assert_eq!(decoded, 1_000_001);

    {
        let mut conn = pool.get_conn().await.unwrap();
        fresh(&mut conn, "DROP TABLE IF EXISTS big_tx").await;
        fresh(
            &mut conn,
            "CREATE TABLE big_tx(id INT NOT NULL PRIMARY KEY, payload LONGTEXT NOT NULL) ENGINE=InnoDB",
        )
        .await;
    }
    let small = Limits {
        shard_rows: 64,
        parallelism: 3,
        batch_bytes: 4 * 1024 * 1024,
        binlog_batch_bytes: 8 * 1024 * 1024,
        binlog_batch_changes: 50,
        ..Limits::default()
    };
    let start = connector
        .snapshot("big_tx", "big-tx-1", Some("start"), &small)
        .await
        .expect("empty baseline");
    let mut writer = pool.get_conn().await.unwrap();
    let started = std::time::Instant::now();
    fresh(
        &mut writer,
        &format!(
            "INSERT INTO big_tx(id,payload) \
             SELECT n, REPEAT('q',131072) FROM (\
               SELECT a.d+10*b.d+100*c.d+1000*d.d AS n \
               FROM {digits} a CROSS JOIN {digits} b CROSS JOIN {digits} c CROSS JOIN {digits} d\
             ) t WHERE n < 2048"
        ),
    )
    .await;
    let high = get_position(&mut writer).await.unwrap();
    let mut single_transaction_seen = false;
    let (_, changes, handles) = replay_until(
        &connector,
        &pool,
        "big_tx",
        "big-tx-1",
        start.handle.clone(),
        high,
        &small,
        |handle, _| {
            for transaction in &handle.transactions {
                if transaction.changes == 2048 {
                    single_transaction_seen = true;
                    assert!(
                        transaction.bytes >= 268_435_456,
                        "transaction must be >=256 MiB"
                    );
                }
            }
        },
    )
    .await;
    assert!(
        single_transaction_seen,
        "2048 x 128 KiB must be one streamed transaction"
    );
    assert_eq!(changes.len(), 2048);
    let payload = "q".repeat(131072);
    let mut keys = vec![false; 2048];
    for change in changes {
        let row = change.after.unwrap();
        let id = row["id"].as_u64().unwrap() as usize;
        assert!(!std::mem::replace(&mut keys[id], true));
        assert_eq!(row["payload"], payload);
    }
    eprintln!(
        ">=256 MiB single transaction replayed in {} batches and {:?}",
        handles.len(),
        started.elapsed()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires scripts/test_p04_mysql_source.py real services"]
async fn live_06_rotated_binlog_quota_retry_and_exact_resume() {
    use flowra_mysql_source::binlog::log_ranges;

    const FILES: usize = 65;
    const ROWS: usize = 1600;
    let source = connector().await;
    let mut writer = writer_pool(&source).get_conn().await.unwrap();
    fresh(&mut writer, "DROP TABLE IF EXISTS rotated").await;
    fresh(
        &mut writer,
        "CREATE TABLE rotated(id INT PRIMARY KEY, payload VARCHAR(680) NOT NULL) ENGINE=InnoDB",
    )
    .await;
    let mut limits = Limits {
        max_binlog_files: FILES - 1,
        binlog_batch_bytes: 128 * 1024 * 1024,
        binlog_batch_changes: 110_000,
        batch_bytes: 512 * 1024,
        ..Limits::default()
    };
    let start = source
        .snapshot("rotated", "rotate", Some("start"), &limits)
        .await
        .unwrap()
        .handle;
    let mut commits = Vec::new();
    for file in 0..FILES {
        if file > 0 {
            fresh(&mut writer, "FLUSH BINARY LOGS").await;
        }
        let values = (file * ROWS..(file + 1) * ROWS)
            .map(|i| format!("({i},REPEAT('x',680))"))
            .collect::<Vec<_>>()
            .join(",");
        fresh(&mut writer, &format!("INSERT INTO rotated VALUES {values}")).await;
        commits.push(get_position(&mut writer).await.unwrap());
    }
    let high = commits.last().unwrap();
    let ranges = log_ranges(&mut writer, &start.position, high, FILES)
        .await
        .unwrap();
    assert_eq!(ranges.len(), FILES);
    let bytes: u64 = ranges.iter().map(|(_, lo, hi)| hi - lo).sum();
    assert!(bytes > 32 * 1024 * 1024);
    let retry = || Some(start.handle.as_str());
    let error = source
        .snapshot("rotated", "rotate", retry(), &limits)
        .await
        .unwrap_err();
    assert_eq!(error.code, "binlog_limit_exceeded");
    assert_eq!(
        source
            .store()
            .get_handle(&start.handle)
            .await
            .unwrap()
            .position,
        start.position
    );

    limits.max_binlog_files = FILES;
    let timer = std::time::Instant::now();
    let batch = source
        .snapshot("rotated", "rotate", retry(), &limits)
        .await
        .unwrap()
        .handle;
    let elapsed = timer.elapsed();
    assert_eq!(batch.parent.as_deref(), retry());
    assert_eq!(batch.position.file, high.file);
    assert_eq!(batch.position.offset, high.offset);
    assert_eq!(batch.transactions.len(), FILES);
    assert_eq!(batch.changes, (FILES * ROWS) as u64);
    let encoded = batch.change_chunks.iter().map(|c| c.bytes).sum::<u64>();
    assert!(encoded > 64 * 1024 * 1024);
    assert!(batch.change_chunks.len() > FILES);
    eprintln!(
        "rotation: {FILES} files, {bytes} binlog bytes, {encoded} encoded bytes, {} changes in {elapsed:?}",
        batch.changes
    );
    let mut gtids = std::collections::HashSet::new();
    for (tx, pos) in batch.transactions.iter().zip(&commits) {
        assert_eq!(tx.commit.file, pos.file);
        assert_eq!(tx.commit.offset, pos.offset);
        assert!(gtids.insert(tx.gtid.as_ref().unwrap()));
        assert_eq!(tx.changes, ROWS as u64);
    }
    let payload = "x".repeat(680);
    let mut page = batch.clone();
    let mut i = 0;
    for chunk in &batch.change_chunks {
        page.change_chunks = vec![chunk.clone()];
        let changes = source.change_rows(&page).await.unwrap();
        assert_eq!(changes.len() as u64, chunk.rows);
        for change in changes {
            assert_eq!(change.tx, (i / ROWS) as u64);
            assert_eq!(change.seq, (i % ROWS) as u64);
            assert_eq!(change.primary_key, i);
            assert!(change.before.is_none());
            let row = change.after.unwrap();
            assert_eq!(row["id"], i);
            assert_eq!(row["payload"], payload);
            i += 1;
        }
    }
    assert_eq!(i, FILES * ROWS);
    fresh(&mut writer, "DELETE FROM rotated WHERE id=0").await;
    let next = source
        .snapshot("rotated", "rotate", Some(&batch.handle), &limits)
        .await
        .unwrap();
    let tail = source.change_rows(&next.handle).await.unwrap();
    assert_eq!(tail.len(), 1);
    assert_eq!(tail[0].before.as_ref().unwrap()["id"], 0);
    assert!(tail[0].after.is_none());
}

#[tokio::test]
#[ignore = "requires scripts/test_p04_mysql_source.py real services"]
async fn live_07_sparse_unsigned_boundaries_and_exact_quotas() {
    let source = connector().await;
    let pool = writer_pool(&source);
    let mut writer = pool.get_conn().await.unwrap();
    let id = writer.id();
    fresh(&mut writer, "SET @flowra_session_marker=42").await;
    drop(writer);
    // Wait for the asynchronous connection reset. The pool must reuse the
    // same TLS connection without exposing the previous session's variables.
    tokio::time::timeout(Duration::from_secs(5), async {
        while pool.metrics().connections_in_pool.load(Ordering::Relaxed) == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("connection never returned to idle pool");
    let mut writer = pool.get_conn().await.unwrap();
    assert_eq!(writer.id(), id);
    let reset: Option<u8> = writer
        .query_first("SELECT @flowra_session_marker IS NULL AND @@session.time_zone = '+00:00'")
        .await
        .unwrap();
    assert_eq!(reset, Some(1));
    fresh(&mut writer, "DROP TABLE IF EXISTS sparse_keys").await;
    fresh(
        &mut writer,
        "CREATE TABLE sparse_keys(id BIGINT UNSIGNED PRIMARY KEY) ENGINE=InnoDB",
    )
    .await;
    let mut limits = Limits {
        parallelism: 1,
        shard_rows: 2,
        max_shards: 2,
        snapshot_max_rows: 4,
        ..Limits::default()
    };
    let empty = source
        .snapshot("sparse_keys", "empty", None, &limits)
        .await
        .unwrap();
    assert_eq!(empty.handle.shard_count, 1);
    assert!(empty.handle.cuts.is_empty());
    let keys = [0, 17, 1_u64 << 63, u64::MAX];
    let expected = keys
        .iter()
        .map(|id| format!("{{\"id\":{id}}}\n").len() as u64)
        .sum::<u64>();
    fresh(
        &mut writer,
        "INSERT INTO sparse_keys VALUES (17),(18446744073709551615),(0),(9223372036854775808)",
    )
    .await;
    limits.snapshot_max_bytes = expected - 1;
    let err = source
        .snapshot("sparse_keys", "quota", None, &limits)
        .await
        .unwrap_err();
    assert_eq!(err.code, "snapshot_quota_exceeded");
    limits.snapshot_max_bytes = expected;
    let exact = source
        .snapshot("sparse_keys", "exact", None, &limits)
        .await
        .unwrap();
    assert_eq!(exact.handle.cuts.len(), 1);
    assert_eq!(exact.handle.cuts[0].to_json(), keys[2]);
    assert_eq!(exact.handle.shard_count, 2);
    let rows = source.snapshot_rows(&exact.handle).await.unwrap();
    assert_eq!(rows.len(), keys.len());
    for (row, key) in rows.iter().zip(keys) {
        assert_eq!(row["id"], key);
    }
    fresh(&mut writer, "INSERT INTO sparse_keys VALUES (42)").await;
    let err = source
        .snapshot("sparse_keys", "overflow", None, &limits)
        .await
        .unwrap_err();
    assert_eq!(err.code, "too_many_shards");
    fresh(&mut writer, "DELETE FROM sparse_keys WHERE id=42").await;
    let retry = source
        .snapshot("sparse_keys", "retry", None, &limits)
        .await
        .unwrap();
    assert_eq!(retry.handle.plan_digest, exact.handle.plan_digest);
    assert_eq!(source.snapshot_rows(&retry.handle).await.unwrap(), rows);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires scripts/test_p04_mysql_source.py real services"]
async fn live_08_source_outage_tamper_and_exact_resume() {
    let connector = connector().await;
    let profile = connector.profile().clone();
    let container = require_env("FLOWRA_P04_MYSQL_CONTAINER");
    let ResolvedState::Postgres(pg) = &profile.state else {
        panic!("source fault test requires separate PostgreSQL metadata");
    };
    let records = PgMetadataStore::connect(pg).await.unwrap();
    let pool = writer_pool(&connector);
    let mut writer = pool.get_conn().await.unwrap();
    fresh(&mut writer, "DROP TABLE IF EXISTS fault_items").await;
    fresh(
        &mut writer,
        "CREATE TABLE fault_items(id INT NOT NULL PRIMARY KEY, v VARCHAR(64) NOT NULL) ENGINE=InnoDB",
    )
    .await;
    let baseline = connector
        .snapshot(
            "fault_items",
            "fault-live-1",
            Some("start"),
            &Limits::default(),
        )
        .await
        .unwrap();
    fresh(
        &mut writer,
        "INSERT INTO fault_items VALUES (1,'one'),(2,'two')",
    )
    .await;
    let first = connector
        .snapshot(
            "fault_items",
            "fault-live-1",
            Some(&baseline.handle.handle),
            &Limits::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        first.handle.parent.as_deref(),
        Some(baseline.handle.handle.as_str())
    );
    let first_changes = connector.change_rows(&first.handle).await.unwrap();
    assert_eq!(first_changes.len(), 2);
    assert_eq!(first_changes[0].after.as_ref().unwrap()["v"], "one");
    assert_eq!(first_changes[1].after.as_ref().unwrap()["v"], "two");

    fresh(&mut writer, "INSERT INTO fault_items VALUES (3,'three')").await;
    fresh(&mut writer, "UPDATE fault_items SET v='TWO' WHERE id=2").await;
    fresh(&mut writer, "DELETE FROM fault_items WHERE id=1").await;
    drop(writer);
    drop(pool);
    let handles_before_outage = handle_record_count(&records).await;

    // Source outage: the plugin must fail explicitly, preserve the durable
    // parent handle and leave any later matching transaction unconsumed.
    let stopped = docker_status(&["stop", "-t", "1", &container]).await;
    assert!(
        stopped.status.success(),
        "stop mysql: {}",
        String::from_utf8_lossy(&stopped.stderr)
    );
    let error = connector
        .snapshot(
            "fault_items",
            "fault-live-1",
            Some(&first.handle.handle),
            &Limits::default(),
        )
        .await
        .expect_err("request against stopped source must fail");
    assert_eq!(error.code, "mysql_error");
    assert_eq!(
        handle_record_count(&records).await,
        handles_before_outage,
        "failed request published a new handle"
    );
    assert_eq!(
        connector
            .store()
            .get_handle(&first.handle.handle)
            .await
            .unwrap()
            .position,
        first.handle.position
    );

    let started = docker_status(&["start", &container]).await;
    assert!(
        started.status.success(),
        "start mysql: {}",
        String::from_utf8_lossy(&started.stderr)
    );
    let retry_pool = build_mysql_pool(&profile, 2).unwrap();
    let mut ready = false;
    for _ in 0..120 {
        if let Ok(mut conn) = retry_pool.get_conn().await
            && conn.query_drop("SELECT 1").await.is_ok()
        {
            ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    assert!(ready, "mysql did not become ready after restart");
    drop(retry_pool);
    let retry = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            match connector
                .snapshot(
                    "fault_items",
                    "fault-live-1",
                    Some(&first.handle.handle),
                    &Limits::default(),
                )
                .await
            {
                Ok(result) => return result,
                Err(error) if error.code == "mysql_error" => {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                Err(error) => panic!("unexpected retry error: {error:?}"),
            }
        }
    })
    .await
    .expect("source connector did not recover after MySQL restart");
    assert_eq!(
        retry.handle.parent.as_deref(),
        Some(first.handle.handle.as_str())
    );
    let pool = writer_pool(&connector);
    let mut writer = pool.get_conn().await.unwrap();
    let high_after_restart = get_position(&mut writer).await.unwrap();
    assert_eq!(retry.handle.position, high_after_restart);
    let retry_changes = connector.change_rows(&retry.handle).await.unwrap();
    assert_eq!(retry_changes.len(), 3);
    assert_eq!(retry_changes[0].after.as_ref().unwrap()["v"], "three");
    assert_eq!(retry_changes[1].before.as_ref().unwrap()["v"], "two");
    assert_eq!(retry_changes[1].after.as_ref().unwrap()["v"], "TWO");
    assert_eq!(retry_changes[2].before.as_ref().unwrap()["v"], "one");
    assert_eq!(retry_changes[2].after, None);

    // Binlog tamper: rotate the transaction into a closed file and flip one
    // payload bit. The event's CRC32 must reject it without advancing.
    fresh(
        &mut writer,
        "INSERT INTO fault_items VALUES (4,'four'),(5,'five')",
    )
    .await;
    let parent = retry.handle.clone();
    fresh(&mut writer, "FLUSH BINARY LOGS").await;
    let high_after_flush = get_position(&mut writer).await.unwrap();
    assert_ne!(
        high_after_flush.file, parent.position.file,
        "parent binlog file must be rotated and closed"
    );
    let path = format!("/var/lib/mysql/{}", parent.position.file);
    let header = docker_exec(
        &container,
        &format!("od -An -tu1 -j {} -N 19 {path}", parent.position.offset),
    )
    .await;
    assert!(
        header.status.success(),
        "read binlog event header: {}",
        String::from_utf8_lossy(&header.stderr)
    );
    let header_bytes: Vec<u8> = String::from_utf8(header.stdout)
        .unwrap()
        .split_whitespace()
        .map(|value| value.parse().unwrap())
        .collect();
    assert_eq!(header_bytes.len(), 19);
    let event_size = u32::from_le_bytes([
        header_bytes[9],
        header_bytes[10],
        header_bytes[11],
        header_bytes[12],
    ]) as usize;
    assert!(event_size > 23, "unexpected binlog event size {event_size}");
    let tamper_offset = parent.position.offset as usize + 19 + (event_size - 23) / 2;
    let original_output = docker_exec(
        &container,
        &format!("od -An -tu1 -j {tamper_offset} -N 1 {path}"),
    )
    .await;
    assert!(
        original_output.status.success(),
        "read binlog payload byte: {}",
        String::from_utf8_lossy(&original_output.stderr)
    );
    let original: u8 = String::from_utf8(original_output.stdout)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let tampered = original ^ 0x01;
    let handles_before_tamper = handle_record_count(&records).await;
    let written = docker_exec(
        &container,
        &format!(
            "printf '\\{:03o}' | dd of={path} bs=1 seek={tamper_offset} conv=notrunc status=none",
            tampered
        ),
    )
    .await;
    assert!(
        written.status.success(),
        "tamper binlog: {}",
        String::from_utf8_lossy(&written.stderr)
    );
    let error = connector
        .snapshot(
            "fault_items",
            "fault-live-1",
            Some(&parent.handle),
            &Limits::default(),
        )
        .await
        .expect_err("tampered binlog must be rejected");
    assert_eq!(error.code, "binlog_checksum_failed");
    assert_eq!(
        handle_record_count(&records).await,
        handles_before_tamper,
        "tampered batch published a handle"
    );
    assert_eq!(
        connector
            .store()
            .get_handle(&parent.handle)
            .await
            .unwrap()
            .position,
        parent.position
    );

    // Restoring the byte lets the same resident connector resume exactly once.
    let restored = docker_exec(
        &container,
        &format!(
            "printf '\\{:03o}' | dd of={path} bs=1 seek={tamper_offset} conv=notrunc status=none",
            original
        ),
    )
    .await;
    assert!(
        restored.status.success(),
        "restore binlog: {}",
        String::from_utf8_lossy(&restored.stderr)
    );
    let synced = docker_exec(&container, "sync").await;
    assert!(synced.status.success());
    let resumed = connector
        .snapshot(
            "fault_items",
            "fault-live-1",
            Some(&parent.handle),
            &Limits::default(),
        )
        .await
        .expect("retry after restoring binlog byte");
    assert_eq!(
        resumed.handle.parent.as_deref(),
        Some(parent.handle.as_str())
    );
    assert_eq!(resumed.handle.position, high_after_flush);
    let resumed_changes = connector.change_rows(&resumed.handle).await.unwrap();
    assert_eq!(resumed_changes.len(), 2);
    assert_eq!(resumed_changes[0].after.as_ref().unwrap()["v"], "four");
    assert_eq!(resumed_changes[1].after.as_ref().unwrap()["v"], "five");

    let fresh_handle = connector
        .snapshot("fault_items", "fault-fresh", None, &Limits::default())
        .await
        .unwrap();
    let rows = row_by_id(connector.snapshot_rows(&fresh_handle.handle).await.unwrap());
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[&2]["v"], "TWO");
    assert_eq!(rows[&3]["v"], "three");
    assert_eq!(rows[&4]["v"], "four");
    assert_eq!(rows[&5]["v"], "five");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires scripts/test_p04_mysql_source.py real services"]
async fn live_09_compressed_binlog_is_rejected_and_parent_preserved() {
    let source = connector().await;
    let profile = source.profile().clone();
    let ResolvedState::Postgres(pg) = &profile.state else {
        panic!("compressed binlog test requires separate PostgreSQL metadata");
    };
    let records = PgMetadataStore::connect(pg).await.unwrap();
    let pool = writer_pool(&source);
    let mut writer = pool.get_conn().await.unwrap();
    fresh(&mut writer, "DROP TABLE IF EXISTS compressed_items").await;
    fresh(
        &mut writer,
        "CREATE TABLE compressed_items(id INT NOT NULL PRIMARY KEY, note VARCHAR(4096) NOT NULL) ENGINE=InnoDB",
    )
    .await;
    let baseline = source
        .snapshot(
            "compressed_items",
            "compressed-live",
            Some("start"),
            &Limits::default(),
        )
        .await
        .unwrap();
    fresh(
        &mut writer,
        "INSERT INTO compressed_items VALUES (1,'small')",
    )
    .await;
    let first = source
        .snapshot(
            "compressed_items",
            "compressed-live",
            Some(&baseline.handle.handle),
            &Limits::default(),
        )
        .await
        .unwrap();
    assert_eq!(source.change_rows(&first.handle).await.unwrap().len(), 1);

    // Only this writer session compresses, so the connector's preflight sees
    // compression disabled and must reject the actual payload event mid-replay.
    fresh(&mut writer, "SET SESSION binlog_transaction_compression=ON").await;
    fresh(
        &mut writer,
        "INSERT INTO compressed_items VALUES (2, REPEAT('x', 4000))",
    )
    .await;
    let handles_before = handle_record_count(&records).await;
    let error = source
        .snapshot(
            "compressed_items",
            "compressed-live",
            Some(&first.handle.handle),
            &Limits::default(),
        )
        .await
        .expect_err("compressed binlog transaction payload must be rejected");
    assert_eq!(error.code, "binlog_transaction_compression_unsupported");
    assert_eq!(handle_record_count(&records).await, handles_before);
    assert_eq!(
        source
            .store()
            .get_handle(&first.handle.handle)
            .await
            .unwrap()
            .position,
        first.handle.position
    );

    // A new resident connector must also fail closed at preflight when the
    // server default enables transaction compression.
    fresh(
        &mut writer,
        "SET SESSION binlog_transaction_compression=OFF",
    )
    .await;
    fresh(&mut writer, "SET GLOBAL binlog_transaction_compression=ON").await;
    let strict = connector().await;
    let rejected = strict
        .snapshot(
            "compressed_items",
            "compressed-strict",
            Some("start"),
            &Limits::default(),
        )
        .await
        .expect_err("new connector must reject compressed transaction configuration");
    assert_eq!(rejected.code, "binlog_transaction_compression_unsupported");
    fresh(&mut writer, "SET GLOBAL binlog_transaction_compression=OFF").await;
    assert_eq!(handle_record_count(&records).await, handles_before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires scripts/test_p04_mysql_source.py real services"]
async fn live_10_encrypted_binlog_is_rejected_before_replay() {
    let profile = load_profile("flowra-encrypted").unwrap();
    let ResolvedState::Postgres(pg) = &profile.state else {
        panic!("encrypted binlog test requires separate PostgreSQL metadata");
    };
    let records = PgMetadataStore::connect(pg).await.unwrap();
    let source = Connector::open(profile.clone()).await.unwrap();
    let pool = build_mysql_pool(&profile, 4).unwrap();
    let mut writer = pool.get_conn().await.unwrap();
    let encrypted: Option<u8> = writer
        .query_first("SELECT @@binlog_encryption")
        .await
        .unwrap();
    assert_eq!(encrypted, Some(1), "fixture server must encrypt binlogs");
    fresh(&mut writer, "DROP TABLE IF EXISTS encrypted_items").await;
    fresh(
        &mut writer,
        "CREATE TABLE encrypted_items(id INT NOT NULL PRIMARY KEY, v INT NOT NULL) ENGINE=InnoDB",
    )
    .await;
    let baseline = source
        .snapshot(
            "encrypted_items",
            "encrypted-live",
            Some("start"),
            &Limits::default(),
        )
        .await
        .expect("empty encrypted range has nothing to replay");
    assert_eq!(baseline.handle.kind, flowra_mysql_source::HandleKind::Cdc);
    fresh(&mut writer, "INSERT INTO encrypted_items VALUES (1,10)").await;
    let handles_before = handle_record_count(&records).await;
    let error = source
        .snapshot(
            "encrypted_items",
            "encrypted-live",
            Some(&baseline.handle.handle),
            &Limits::default(),
        )
        .await
        .expect_err("encrypted binlog ranges must be rejected");
    assert_eq!(error.code, "encrypted_log_unsupported");
    assert_eq!(handle_record_count(&records).await, handles_before);
    assert_eq!(
        source
            .store()
            .get_handle(&baseline.handle.handle)
            .await
            .unwrap()
            .position,
        baseline.handle.position
    );
    let discover = source
        .discover(
            Some("encrypted_items"),
            Some(&baseline.handle.handle),
            &Limits::default(),
        )
        .await
        .expect_err("resume discovery must not claim an encrypted range is readable");
    assert_eq!(discover.code, "encrypted_log_unsupported");
}
