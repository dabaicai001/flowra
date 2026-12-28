//! Real-service fresh writes through the resident native-v1 plugin.
//! Run only via scripts/test_p04_mysql_source.py in its disposable Linux setup.
#[path = "pressure/relay.rs"]
mod relay;

use std::env;
use std::fs;
use std::io::Write;
use std::process::Stdio;
use std::time::Duration;

use flowra_mysql_source::binlog::get_position;
use flowra_mysql_source::profile::ResolvedState;
use flowra_mysql_source::{
    BinlogPosition, Connector, HANDLE_SCOPE, RowChange, build_mysql_pool, load_profile,
};
use flowra_native_sdk::{API_VERSION, MAX_FRAME_BYTES, NativeRequest, NativeResponse};
use flowra_store::{PgMetadataStore, RecordOrder, RuntimeRecordsStore};
use mysql_async::Conn;
use mysql_async::prelude::*;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::{Child, Command};
use tokio::sync::mpsc;
use tokio::time::{Instant, sleep_until, timeout};

const ROWS: usize = 512;
const CHANGES: usize = ROWS + 2;
const CHUNK: usize = 128 * 1024;
const MAX_ROW: usize = 1024;
const TX_PER_BATCH: usize = 4;
const PERIOD: Duration = Duration::from_millis(250);

struct Plugin {
    child: Child,
    serial: u64,
    ticks_per_second: u64,
    _profile: tempfile::NamedTempFile,
}

impl Plugin {
    fn start(endpoint: String) -> Self {
        let mut profiles: Value =
            serde_json::from_slice(&fs::read(env::var("FLOWRA_NATIVE_PROFILES").unwrap()).unwrap())
                .unwrap();
        profiles["profiles"]["flowra"]["objects"]["endpoint"] = json!(endpoint);
        let file = tempfile::NamedTempFile::new().unwrap();
        serde_json::to_writer(file.as_file(), &profiles).unwrap();
        let child = Command::new(env::var("FLOWRA_P04_PLUGIN_BIN").unwrap())
            .env_clear()
            .env("FLOWRA_NATIVE_PROFILES", file.path())
            .env("FLOWRA_VAULT", env::var("FLOWRA_VAULT").unwrap())
            .env(
                "FLOWRA_VAULT_KEY_FILE",
                env::var("FLOWRA_VAULT_KEY_FILE").unwrap(),
            )
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let hz = std::process::Command::new("getconf")
            .arg("CLK_TCK")
            .output()
            .unwrap();
        let ticks_per_second = String::from_utf8(hz.stdout)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        Self {
            child,
            serial: 0,
            ticks_per_second,
            _profile: file,
        }
    }

    async fn request(&mut self, cursor: &str) -> NativeResponse {
        self.serial += 1;
        let frame = serde_json::to_vec(&NativeRequest {
            api_version: API_VERSION.into(),
            id: self.serial,
            operation: "snapshot".into(),
            input: json!({"snapshotId":"pressure"}),
            config: json!({"profile":"flowra", "table":"pressure", "cdc":cursor,
                "max_row_bytes":MAX_ROW, "batch_bytes":CHUNK, "max_manifest_objects":16,
                "binlog_batch_changes":CHANGES*TX_PER_BATCH, "max_transaction_changes":CHANGES}),
        })
        .unwrap();
        let input = self.child.stdin.as_mut().unwrap();
        input.write_u32(frame.len() as u32).await.unwrap();
        input.write_all(&frame).await.unwrap();
        input.flush().await.unwrap();
        let output = self.child.stdout.as_mut().unwrap();
        let len = output.read_u32().await.unwrap() as usize;
        assert!((1..=MAX_FRAME_BYTES).contains(&len));
        let mut bytes = vec![0; len];
        output.read_exact(&mut bytes).await.unwrap();
        let response: NativeResponse = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(response.id, self.serial);
        assert_eq!(response.api_version, API_VERSION);
        response
    }

    fn usage(&self) -> (u64, u64) {
        let pid = self.child.id().unwrap();
        let stat = fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
        let ticks = stat
            .split_whitespace()
            .skip(13)
            .take(2)
            .map(|v| v.parse::<u64>().unwrap())
            .sum::<u64>();
        let status = fs::read_to_string(format!("/proc/{pid}/status")).unwrap();
        let peak = status
            .lines()
            .find_map(|line| line.strip_prefix("VmHWM:"))
            .unwrap()
            .split_whitespace()
            .next()
            .unwrap()
            .parse()
            .unwrap();
        (ticks * 1000 / self.ticks_per_second, peak)
    }
}

fn successful(response: NativeResponse) -> String {
    assert!(
        response.ok,
        "plugin error: {:?}",
        response.error.map(|e| e.code)
    );
    response.result.unwrap()["snapshot"]["handle"]
        .as_str()
        .unwrap()
        .to_owned()
}

async fn commit(writer: &mut Conn, tx: usize) -> (BinlogPosition, Instant) {
    let base = tx * ROWS;
    let values = (base..base + ROWS)
        .map(|key| format!("({key},REPEAT('x',256))"))
        .collect::<Vec<_>>()
        .join(",");
    writer.query_drop("START TRANSACTION").await.unwrap();
    writer
        .query_drop(format!("INSERT INTO pressure VALUES {values}"))
        .await
        .unwrap();
    writer
        .exec_drop("UPDATE pressure SET note='changed' WHERE id=?", (base,))
        .await
        .unwrap();
    writer
        .exec_drop("DELETE FROM pressure WHERE id=?", (base + 1,))
        .await
        .unwrap();
    writer.query_drop("COMMIT").await.unwrap();
    let acknowledged = Instant::now();
    (get_position(writer).await.unwrap(), acknowledged)
}

fn verify(changes: &[RowChange], first: usize, count: usize) {
    assert_eq!(changes.len(), count * CHANGES);
    let original = "x".repeat(256);
    for (i, change) in changes.iter().enumerate() {
        let tx = i / CHANGES;
        let seq = i % CHANGES;
        let key = (first + tx) * ROWS + seq % ROWS;
        assert_eq!(change.tx as usize, tx);
        assert_eq!(change.seq as usize, seq);
        assert_eq!(change.primary_key, key);
        assert_eq!(change.before.is_some(), seq >= ROWS);
        assert_eq!(change.after.is_some(), seq != ROWS + 1);
        if let Some(before) = &change.before {
            assert_eq!(before["id"], key);
            assert_eq!(before["note"], original);
        }
        if let Some(after) = &change.after {
            assert_eq!(after["id"], key);
            assert_eq!(
                after["note"],
                if seq == ROWS { "changed" } else { &original }
            );
        }
    }
}

#[derive(Default)]
struct Phase {
    calls_us: Vec<u64>,
    visibility_us: Vec<u64>,
    max_backlog: usize,
    cpu_ms: u64,
    peak_kib: u64,
    puts: u64,
    bytes: u64,
    wait_us: u64,
    held_us: u64,
}

fn quantiles(samples: &mut [u64]) -> [u64; 3] {
    samples.sort_unstable();
    [50, 95, 99].map(|p| samples[(p * samples.len()).div_ceil(100) - 1])
}

impl Phase {
    fn report(&mut self) -> Value {
        let changes = self.visibility_us.len() * CHANGES;
        assert!(changes > 0 && self.puts > 0);
        json!({"requests":self.calls_us.len(), "changes":changes,
            "request_us":quantiles(&mut self.calls_us),
            "commit_to_response_us":quantiles(&mut self.visibility_us),
            "max_backlog_tx":self.max_backlog, "cpu_ms":self.cpu_ms, "peak_kib":self.peak_kib,
            "puts":self.puts, "put_bytes":self.bytes, "put_wait_us":self.wait_us,
            "injected_hold_us":self.held_us})
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires disposable Linux MySQL TLS, PostgreSQL and RustFS"]
async fn fresh_writes_with_storage_pressure() {
    let seconds: u64 = match env::var("FLOWRA_P04_PRESSURE").as_deref() {
        Ok("ten-minutes") => 600,
        Ok("smoke") => 20,
        _ => panic!("run through the disposable pressure fixture"),
    };
    timeout(Duration::from_secs(seconds + 90), exercise(seconds))
        .await
        .expect("pressure deadline");
}

async fn exercise(seconds: u64) {
    let profile = load_profile("flowra").unwrap();
    assert!(!profile.mode.is_production());
    assert_eq!(profile.mysql.database, "flowra_p04");
    let target = profile
        .objects
        .endpoint
        .strip_prefix("http://")
        .unwrap()
        .parse()
        .unwrap();
    let relay = relay::Relay::open(target).await;
    let mut plugin = Plugin::start(format!("http://{}", relay.address));
    let source = Connector::open(profile.clone()).await.unwrap();
    let ResolvedState::Postgres(pg) = &profile.state else {
        panic!("separate PostgreSQL required")
    };
    let records = PgMetadataStore::connect(pg).await.unwrap();
    let pool = build_mysql_pool(&profile, 4).unwrap();
    let mut writer = pool.get_conn().await.unwrap();
    writer.query_drop("CREATE TABLE pressure(id BIGINT PRIMARY KEY, note VARCHAR(256) NOT NULL) ENGINE=InnoDB").await.unwrap();
    let mut parent = successful(plugin.request("start").await);
    let mut handles = 1;
    // Warm a full insert/update/delete transaction before timed writes.
    let _ = commit(&mut writer, 0).await;
    parent = successful(plugin.request(&parent).await);
    handles += 1;
    let warm = source.store().get_handle(&parent).await.unwrap();
    verify(&source.change_rows(&warm).await.unwrap(), 0, 1);
    assert_eq!(warm.change_chunks.len(), 2);

    // Optional test-only evidence. Never open an existing file or include
    // credentials, row images, handle IDs, server names or SQL.
    let mut samples = env::var_os("FLOWRA_P04_SAMPLES").map(|path| {
        let mut file = fs::File::create_new(path).expect("new evidence path required");
        writeln!(file,"window,begin_us,end_us,tx,backlog_tx,cpu_ms,peak_kib,puts,bytes,wait_us,hold_us,oldest_us,newest_us").unwrap();
        file
    });
    let total = seconds as usize * 4 + 1;
    let (send, mut queue) = mpsc::channel(total);
    let start = Instant::now();
    let writer_task = tokio::spawn(async move {
        let mut max_gap = Duration::ZERO;
        let mut last = start;
        let mut first = None;
        for tx in 1..=total {
            let when = first.unwrap_or(start) + PERIOD * (tx - 1) as u32;
            sleep_until(when).await;
            let (position, now) = commit(&mut writer, tx).await;
            max_gap = max_gap.max(now - last);
            last = now;
            first.get_or_insert(now);
            send.try_send((position, now)).unwrap();
        }
        (last - first.unwrap(), max_gap, writer)
    });
    let window = seconds / 5;
    let mut phases: [Phase; 5] = Default::default();
    let mut consumed = 0;
    let mut fault = false;
    let mut caught_up = None;
    let mut previous = warm.position;
    let mut usage = plugin.usage();
    let mut metrics = relay.sample();
    let mut failure_ms = 0;
    while consumed < total {
        let first = queue.recv().await.unwrap();
        let began = Instant::now();
        let index = ((began - start).as_secs() / window).min(4) as usize;
        assert!(fault || index < 4, "missed pressure window");
        relay.stats.lock().unwrap().delay = index == 3;
        if index == 3 && !fault {
            // Let one object reach RustFS, then drop all subsequent PUTs
            // (including automatic retries) until the plugin reports failure.
            relay.stats.lock().unwrap().break_after = Some(metrics.puts + 1);
            let error = plugin.request(&parent).await;
            assert!(!error.ok && error.result.is_none());
            assert_eq!(error.error.unwrap().code, "shared_storage_unavailable");
            failure_ms = began.elapsed().as_millis();
            let broken = relay.sample();
            assert_eq!(broken.puts, metrics.puts + 1);
            assert_eq!(broken.disconnects, 4);
            assert_eq!(broken.pending, 0);
            assert_eq!(
                source.store().get_handle(&parent).await.unwrap().position,
                previous
            );
            assert!(
                records
                    .list_records(HANDLE_SCOPE, "", RecordOrder::OrdinalAscending, 1, handles)
                    .await
                    .unwrap()
                    .is_empty(),
                "failed attempt published a handle"
            );
            relay.stats.lock().unwrap().break_after = None;
            fault = true;
        }
        let next = successful(plugin.request(&parent).await);
        let completed = Instant::now();
        let phase = &mut phases[index];
        phase.calls_us.push((completed - began).as_micros() as u64);
        let stored = source.store().get_handle(&next).await.unwrap();
        assert_eq!(stored.parent.as_deref(), Some(parent.as_str()));
        assert_eq!(stored.change_chunks.len(), stored.transactions.len() * 2);
        let count = stored.transactions.len();
        assert!((1..=TX_PER_BATCH).contains(&count));
        assert_eq!(stored.changes as usize, count * CHANGES);
        let mut expected = first;
        for (i, tx) in stored.transactions.iter().enumerate() {
            if i != 0 {
                expected = queue.recv().await.unwrap();
            }
            let (pos, time) = &expected;
            assert_eq!((&tx.commit.file, tx.commit.offset), (&pos.file, pos.offset));
            assert_eq!(tx.changes as usize, CHANGES);
            assert!(tx.gtid.is_some());
            phase
                .visibility_us
                .push(completed.saturating_duration_since(*time).as_micros() as u64);
        }
        assert_eq!(
            (&stored.position.file, stored.position.offset),
            (&expected.0.file, expected.0.offset)
        );
        let backlog = queue.len();
        phase.max_backlog = phase.max_backlog.max(backlog);
        if index == 4 && backlog == 0 && caught_up.is_none() {
            caught_up = Some(start.elapsed() - Duration::from_secs(window * 4));
        }
        verify(
            &source.change_rows(&stored).await.unwrap(),
            consumed + 1,
            count,
        );
        consumed += count;
        handles += 1;
        previous = stored.position;
        parent = next;
        let now = relay.sample();
        assert_eq!(now.pending, 0);
        assert!(now.peak <= (CHUNK + MAX_ROW + 1) as u64);
        phase.puts += now.puts - metrics.puts;
        phase.bytes += now.bytes - metrics.bytes;
        phase.wait_us += now.wait_us - metrics.wait_us;
        phase.held_us += now.held_us - metrics.held_us;
        let (cpu, peak) = plugin.usage();
        if let Some(file) = &mut samples {
            let latencies = &phase.visibility_us;
            writeln!(
                file,
                "{index},{},{},{count},{backlog},{},{peak},{},{},{},{},{},{}",
                (began - start).as_micros(),
                (completed - start).as_micros(),
                cpu - usage.0,
                now.puts - metrics.puts,
                now.bytes - metrics.bytes,
                now.wait_us - metrics.wait_us,
                now.held_us - metrics.held_us,
                latencies[latencies.len() - count],
                latencies.last().unwrap()
            )
            .unwrap();
        }
        metrics = now;
        phase.cpu_ms += cpu - usage.0;
        phase.peak_kib = phase.peak_kib.max(peak);
        usage = (cpu, peak);
        assert!(peak <= 128 * 1024, "plugin peak RSS exceeded 128 MiB");
    }
    let (span, gap, mut writer) = writer_task.await.unwrap();
    assert!(span >= Duration::from_secs(seconds));
    assert!(gap < Duration::from_secs(5));
    assert!(fault && phases[3].held_us > 0 && phases[3].max_backlog > 0);
    let recovered = caught_up.expect("did not catch up");
    assert!(
        recovered < Duration::from_secs(window.min(60)),
        "catch-up took {recovered:?}, limit {}s, phase backlogs {:?}",
        window.min(60),
        phases.each_ref().map(|phase| phase.max_backlog)
    );
    let final_pos = get_position(&mut writer).await.unwrap();
    assert_eq!(
        (previous.file, previous.offset),
        (final_pos.file, final_pos.offset)
    );
    let mut rows = writer
        .query_iter("SELECT id,note FROM pressure ORDER BY id")
        .await
        .unwrap();
    let mut checked = 0;
    while let Some(row) = rows.next().await.unwrap() {
        let (key, note): (usize, String) = mysql_async::from_row(row);
        let offset = checked % (ROWS - 1);
        let id = checked / (ROWS - 1) * ROWS + offset + usize::from(offset > 0);
        assert_eq!(key, id);
        if offset == 0 {
            assert_eq!(note, "changed")
        } else {
            assert_eq!(note, "x".repeat(256))
        }
        checked += 1;
    }
    assert_eq!(checked, (total + 1) * (ROWS - 1));
    drop(plugin.child.stdin.take());
    assert!(plugin.child.wait().await.unwrap().success());
    println!(
        "P04_PRESSURE {}",
        json!({"seconds":seconds, "span_ms":span.as_millis(),
        "max_write_gap_ms":gap.as_millis(), "transactions":consumed,"changes":consumed*CHANGES,
        "verified_rows_including_warmup":checked, "peak_put_bytes":metrics.peak,
        "disconnects":metrics.disconnects, "failure_ms":failure_ms,"caught_up_ms":recovered.as_millis(),
        "windows":phases.iter_mut().map(Phase::report).collect::<Vec<_>>()})
    );
}
