//! Disposable P05 throughput and tail-latency benchmark (not a CI gate host).

use flowra_mysql_sink::{MysqlSink, SchemaPolicy};
use flowra_mysql_source::{Connector, Limits, build_mysql_pool, load_profile};
use mysql_async::Conn;
use mysql_async::prelude::*;
use std::time::Instant;

const BASE_ROWS: u64 = 20_000;
const ROUNDS: usize = 10;
const CHANGES_PER_ROUND: u64 = 1_000;

fn bench_limits() -> Limits {
    Limits {
        shard_rows: 1_000_000,
        ..Limits::default()
    }
}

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

async fn fresh(conn: &mut Conn, sql: &str) {
    conn.query_drop(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

fn cpu_ms() -> u64 {
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap();
    let after = &stat[stat.rfind(')').unwrap() + 2..];
    let fields: Vec<&str> = after.split_whitespace().collect();
    // Field 3 is state at index 0; utime/stime are fields 14/15.
    let ticks: u64 = [fields[11], fields[12]]
        .iter()
        .map(|value| value.parse::<u64>().unwrap())
        .sum();
    ticks * 10
}

fn peak_rss_kib() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix("VmHWM:"))
        .and_then(|rest| rest.split_whitespace().next())
        .and_then(|value| value.parse().ok())
        .unwrap_or(0)
}

fn quantiles_ms(mut samples: Vec<f64>) -> [f64; 3] {
    samples.sort_by(|a, b| a.partial_cmp(b).unwrap());
    [50, 95, 99].map(|percent| {
        let index = (percent * samples.len()).div_ceil(100).saturating_sub(1);
        samples[index] * 1000.0
    })
}

async fn run(conn: &mut Conn, sql: &str) {
    fresh(conn, sql).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires scripts/test_p05_mysql_sink.py real services with FLOWRA_P05_BENCH=1"]
async fn bench_apply_throughput_and_tail_latency() {
    let source = source().await;
    let sink = sink().await;
    let source_pool = build_mysql_pool(source.profile(), 8).unwrap();
    let mut writer = source_pool.get_conn().await.unwrap();
    let target_pool = build_mysql_pool(sink.profile(), 8).unwrap();
    let mut target = target_pool.get_conn().await.unwrap();
    for conn in [&mut writer, &mut target] {
        fresh(conn, "DROP TABLE IF EXISTS bench_items").await;
        fresh(
            conn,
            "CREATE TABLE bench_items(id BIGINT NOT NULL PRIMARY KEY, \
             amount DECIMAL(12,2) NULL, note VARCHAR(32) NOT NULL) ENGINE=InnoDB",
        )
        .await;
    }
    fresh(&mut writer, "DROP TABLE IF EXISTS bench_digits").await;
    fresh(
        &mut writer,
        "CREATE TABLE bench_digits(d INT NOT NULL PRIMARY KEY) ENGINE=InnoDB",
    )
    .await;
    fresh(
        &mut writer,
        "INSERT INTO bench_digits VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)",
    )
    .await;
    fresh(
        &mut writer,
        "INSERT INTO bench_items(id,amount,note) \
         SELECT n, CASE WHEN n % 7 = 0 THEN NULL ELSE n / 100 END, CONCAT('note-', n) \
         FROM (SELECT a.d + 10*b.d + 100*c.d + 1000*d.d + 10000*e.d AS n \
               FROM bench_digits a, bench_digits b, bench_digits c, bench_digits d, \
                    bench_digits e) numbers WHERE n < 20000",
    )
    .await;
    fresh(&mut writer, "DROP TABLE bench_digits").await;

    let base = source
        .snapshot("bench_items", "p05-bench", None, &bench_limits())
        .await
        .unwrap();
    assert_eq!(base.handle.row_count, BASE_ROWS);
    let cpu_start = cpu_ms();
    let started = Instant::now();
    let applied = sink
        .apply(&base.handle.handle, SchemaPolicy::Block)
        .await
        .unwrap();
    let base_seconds = started.elapsed().as_secs_f64();
    assert_eq!(applied["sink"]["written"], BASE_ROWS);
    let mut incremental = Vec::new();
    let mut current = base;
    for round in 0..ROUNDS {
        let start = round as u64 * 1000;
        let update_start = start;
        let delete_start = start + 400;
        let insert_base = 1_000_000 + start;
        run(&mut writer, "START TRANSACTION").await;
        run(
            &mut writer,
            &format!(
                "UPDATE bench_items SET amount=42.42, note='updated' \
                 WHERE id >= {update_start} AND id < {}",
                update_start + 400
            ),
        )
        .await;
        run(
            &mut writer,
            &format!(
                "DELETE FROM bench_items WHERE id >= {delete_start} AND id < {}",
                delete_start + 300
            ),
        )
        .await;
        let mut values = Vec::with_capacity(300);
        for offset in 0..300_u64 {
            let id = insert_base + offset;
            let amount = if id.is_multiple_of(7) {
                "NULL"
            } else {
                "42.42"
            };
            values.push(format!("({id},{amount},'new-{id}')"));
        }
        run(
            &mut writer,
            &format!("INSERT INTO bench_items VALUES {}", values.join(",")),
        )
        .await;
        run(&mut writer, "COMMIT").await;
        let next = source
            .snapshot(
                "bench_items",
                "p05-bench",
                Some(&current.handle.handle),
                &bench_limits(),
            )
            .await
            .unwrap();
        assert_eq!(next.handle.changes, CHANGES_PER_ROUND);
        assert_eq!(next.handle.transactions.len(), 1);
        let started = Instant::now();
        let applied = sink
            .apply(&next.handle.handle, SchemaPolicy::Block)
            .await
            .unwrap();
        let seconds = started.elapsed().as_secs_f64();
        assert_eq!(applied["sink"]["rows"], CHANGES_PER_ROUND);
        incremental.push(seconds);
        current = next;
    }
    let cpu_total = cpu_ms().saturating_sub(cpu_start);
    let peak_rss = peak_rss_kib();
    let incremental_total: f64 = incremental.iter().sum();
    let quantiles_ms = quantiles_ms(incremental.clone());
    fresh(&mut target, "SELECT 1").await;
    println!(
        "P05_BENCH_RUST {}",
        serde_json::json!({
            "base_seconds": base_seconds,
            "incremental_seconds": incremental,
            "base_rows": BASE_ROWS,
            "incremental_changes_total": ROUNDS as u64 * CHANGES_PER_ROUND,
            "base_rows_per_second": BASE_ROWS as f64 / base_seconds,
            "incremental_changes_per_second": (ROUNDS as u64 * CHANGES_PER_ROUND) as f64 / incremental_total,
            "incremental_p50_ms": quantiles_ms[0],
            "incremental_p95_ms": quantiles_ms[1],
            "incremental_p99_ms": quantiles_ms[2],
            "cpu_ms_total": cpu_total,
            "peak_rss_kib": peak_rss,
        })
    );
}
