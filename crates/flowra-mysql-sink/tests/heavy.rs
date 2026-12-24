//! Heavy real-service P05 batch scale verification.

use flowra_mysql_sink::{MysqlSink, SchemaPolicy};
use flowra_mysql_source::{Connector, Limits, build_mysql_pool, load_profile};
use mysql_async::prelude::*;
use mysql_async::{Conn, Pool};

const ROWS: u64 = 1_000_000;

fn profile_name(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.into())
}

async fn source() -> Connector {
    let profile = load_profile(&profile_name("FLOWRA_P05_SOURCE_PROFILE", "source")).unwrap();
    Connector::open(profile).await.unwrap()
}

async fn sink() -> MysqlSink {
    let profile = load_profile(&profile_name("FLOWRA_P05_TARGET_PROFILE", "target")).unwrap();
    MysqlSink::open(profile).await.unwrap()
}

fn writer_pool(result: &Connector) -> Pool {
    build_mysql_pool(result.profile(), 8).unwrap()
}

async fn fresh(conn: &mut Conn, sql: &str) {
    conn.query_drop(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

async fn summary(
    conn: &mut Conn,
) -> (
    u64,
    Option<i64>,
    Option<i64>,
    Option<String>,
    Option<String>,
) {
    let row = conn
        .query_first::<mysql_async::Row, _>(
            "SELECT COUNT(*), MIN(id), MAX(id), CAST(SUM(amount) AS CHAR), \
             CAST(SUM(id) AS CHAR) FROM heavy_items",
        )
        .await
        .unwrap()
        .unwrap();
    (
        row.get::<u64, _>(0).unwrap(),
        row.get::<Option<i64>, _>(1).unwrap(),
        row.get::<Option<i64>, _>(2).unwrap(),
        row.get::<Option<String>, _>(3).unwrap(),
        row.get::<Option<String>, _>(4).unwrap(),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires scripts/test_p05_mysql_sink.py real services"]
async fn heavy_01_million_row_base_and_large_single_transaction_increment() {
    let source = source().await;
    let sink = sink().await;
    let source_pool = writer_pool(&source);
    let mut writer = source_pool.get_conn().await.unwrap();
    let target_pool = build_mysql_pool(sink.profile(), 8).unwrap();
    let mut target = target_pool.get_conn().await.unwrap();
    for conn in [&mut writer, &mut target] {
        fresh(conn, "DROP TABLE IF EXISTS heavy_items").await;
        fresh(
            conn,
            "CREATE TABLE heavy_items(id INT NOT NULL PRIMARY KEY, note VARCHAR(32) NOT NULL, \
             amount DECIMAL(12,2) NULL) ENGINE=InnoDB",
        )
        .await;
    }
    fresh(&mut writer, "DROP TABLE IF EXISTS digits").await;
    fresh(
        &mut writer,
        "CREATE TABLE digits(d INT NOT NULL PRIMARY KEY) ENGINE=InnoDB",
    )
    .await;
    fresh(
        &mut writer,
        "INSERT INTO digits VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)",
    )
    .await;
    let started = std::time::Instant::now();
    fresh(
        &mut writer,
        "INSERT INTO heavy_items(id,note,amount) \
         SELECT n, CONCAT('note-', n), CASE WHEN n % 7 = 0 THEN NULL ELSE n / 100 END \
         FROM (SELECT a.d + 10*b.d + 100*c.d + 1000*d.d + 10000*e.d + 100000*f.d AS n \
               FROM digits a, digits b, digits c, digits d, digits e, digits f) numbers",
    )
    .await;
    fresh(&mut writer, "DROP TABLE digits").await;
    let source_summary = summary(&mut writer).await;
    assert_eq!(source_summary.0, ROWS);

    let base = source
        .snapshot("heavy_items", "p05-heavy", None, &Limits::default())
        .await
        .unwrap();
    assert_eq!(base.handle.row_count, ROWS);
    let started_base = std::time::Instant::now();
    let applied = sink
        .apply(&base.handle.handle, SchemaPolicy::Block)
        .await
        .unwrap();
    let base_seconds = started_base.elapsed().as_secs_f64();
    assert_eq!(applied["sink"]["seq"], 1);
    assert_eq!(applied["sink"]["rows"], ROWS);
    assert_eq!(applied["sink"]["written"], ROWS);
    assert_eq!(applied["sink"]["deleted"], 0);
    assert_eq!(summary(&mut target).await, source_summary);

    // One source transaction with 5,000 updates, 5,000 deletes and 5,000 inserts.
    fresh(&mut writer, "START TRANSACTION").await;
    fresh(
        &mut writer,
        "UPDATE heavy_items SET note='updated', amount=NULL WHERE id < 5000",
    )
    .await;
    fresh(
        &mut writer,
        "DELETE FROM heavy_items WHERE id >= 5000 AND id < 10000",
    )
    .await;
    fresh(
        &mut writer,
        "INSERT INTO heavy_items(id,note,amount) \
         SELECT id + 1000000, CONCAT('new-', id), 42.42 FROM heavy_items \
         WHERE id < 5000",
    )
    .await;
    fresh(&mut writer, "COMMIT").await;
    let changed_summary = summary(&mut writer).await;
    let incremental = source
        .snapshot(
            "heavy_items",
            "p05-heavy",
            Some(&base.handle.handle),
            &Limits::default(),
        )
        .await
        .unwrap();
    assert_eq!(incremental.handle.changes, 15_000);
    assert_eq!(incremental.handle.transactions.len(), 1);
    let started_inc = std::time::Instant::now();
    let applied_inc = sink
        .apply(&incremental.handle.handle, SchemaPolicy::Block)
        .await
        .unwrap();
    let inc_seconds = started_inc.elapsed().as_secs_f64();
    assert_eq!(applied_inc["sink"]["seq"], 2);
    assert_eq!(applied_inc["sink"]["kind"], "incremental");
    assert_eq!(applied_inc["sink"]["rows"], 15_000);
    assert_eq!(applied_inc["sink"]["written"], 10_000);
    assert_eq!(applied_inc["sink"]["deleted"], 10_000);
    assert_eq!(applied_inc["sink"]["transactions"], 1);
    assert_eq!(summary(&mut target).await, changed_summary);
    println!(
        "P05_HEAVY {}",
        serde_json::json!({
            "rows": ROWS,
            "source_setup_seconds": started.elapsed().as_secs_f64(),
            "base_apply_seconds": base_seconds,
            "incremental_apply_seconds": inc_seconds,
            "incremental_changes": 15000,
            "single_transaction": true,
        })
    );
}
