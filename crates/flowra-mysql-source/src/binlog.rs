//! Native MySQL binlog streaming, transaction reassembly, position/GTID
//! tracking, gap/expiry detection and bounded chunk upload.
//!
//! The connector keeps a strict byte-accounting rule: every event must start
//! exactly where the previous event ended, in the requested file/range, with
//! a valid CRC32 checksum. Only a clean early EOF at a transaction boundary
//! permits bounded verified reopens. No partial transaction is ever exposed.

use std::collections::HashMap;

use flowra_plugin_sdk::PluginError;
use flowra_store::ObjectKind;
use futures_util::StreamExt;
use mysql_async::binlog::BinlogChecksumAlg;
use mysql_async::binlog::events::{EventData, RowsEventData};
use mysql_async::prelude::*;
use mysql_async::{Conn, Pool, Row, Row as MyRow};
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;

use crate::limits::Limits;
use crate::profile::ResolvedProfile;
use crate::schema::{TableSchema, describe};
use crate::state::{
    ChangeStats, DdlEvent, HandleStore, LogCodec, MAX_COMPRESSED_INPUT, ObjectRef,
    TransactionManifest,
};
use crate::value::{encode_binlog_row, row_key};
use crate::{bounded_message, err};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BinlogPosition {
    pub file: String,
    pub offset: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gtid: Option<String>,
}

impl BinlogPosition {
    pub fn plain(file: impl Into<String>, offset: u64) -> Self {
        Self {
            file: file.into(),
            offset,
            gtid: None,
        }
    }
}

/// One decoded row change. `before`/`after` are canonical column maps.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RowChange {
    pub tx: u64,
    pub seq: u64,
    pub timestamp: u32,
    pub primary_key: Json,
    pub before: Option<serde_json::Map<String, Json>>,
    pub after: Option<serde_json::Map<String, Json>>,
}

#[derive(Clone, Debug, Default)]
pub struct ChangeBatch {
    /// Optional telemetry for incremental polling, never used to advance a cursor.
    pub source_commit_us: Option<u64>,
    pub window_bytes: Option<u64>,
    pub remaining_bytes: Option<u64>,
    pub chunks: Vec<ObjectRef>,
    pub transactions: Vec<TransactionManifest>,
    pub changes: u64,
    pub bytes: u64,
    pub ddl: Vec<DdlEvent>,
    pub position: Option<BinlogPosition>,
}

#[derive(Clone, Debug, Default)]
pub struct ChangeTransaction {
    pub transactions: Vec<TransactionManifest>,
}

struct Range {
    file: String,
    start: u64,
    end: u64,
}

fn dump_error(error: mysql_async::Error) -> PluginError {
    // Driver diagnostics can include raw packets. Expose only the error code.
    if let mysql_async::Error::Server(server) = &error {
        match server.code {
            1236 => return gap("dump_1236"),
            1094 => return gap("dump_1094"),
            _ => {}
        }
    }
    err(&mysql_error(error).code)
}

fn gap(reason: &'static str) -> PluginError {
    PluginError::detail("binlog_gap", None, reason)
}

async fn open_dump(
    pool: &Pool,
    range: &Range,
    offset: u64,
    resume: Option<&mut Conn>,
) -> Result<mysql_async::BinlogStream, PluginError> {
    let mut connection = pool.get_conn().await.map_err(mysql_error)?;
    if let Some(control) = resume {
        // A non-blocking dump can signal EOF while the source is advancing.
        // Recheck the catalog on the actual replacement session. Never follow
        // a different server or move the requested high watermark.
        let uuid = |row: Option<String>| row.ok_or_else(|| err("source_identity_mismatch"));
        let query = "SELECT @@server_uuid";
        let original = uuid(control.query_first(query).await.map_err(mysql_error)?)?;
        let current = uuid(connection.query_first(query).await.map_err(mysql_error)?)?;
        if original != current || original.is_empty() {
            return Err(err("source_identity_mismatch"));
        }
        let low = BinlogPosition::plain(&range.file, offset);
        let high = BinlogPosition::plain(&range.file, range.end);
        log_ranges(&mut connection, &low, &high, 1).await?;
    }
    let request = mysql_async::BinlogStreamRequest::new(0)
        .with_filename(range.file.as_bytes())
        .with_pos(offset);
    connection
        .get_binlog_stream(request)
        .await
        .map_err(dump_error)
}

#[derive(Default)]
struct TxState {
    gtid: Option<String>,
    source_commit_us: Option<u64>,
    in_tx: bool,
    pending_gtid: bool,
    changes: u64,
    bytes: u64,
    seq: u64,
}

// An active log can report its end to SHOW MASTER STATUS before a dump
// observes all committed events. Bound the budget across the entire window,
// including file rotations. Each reopen revalidates the server and catalog.
fn reopen_delay(
    tx: &TxState,
    range: &Range,
    file: &str,
    expected: u64,
    attempt: usize,
) -> Result<std::time::Duration, PluginError> {
    let reason = if tx.in_tx || tx.pending_gtid {
        "partial_tx"
    } else if file != range.file || expected < range.start || expected >= range.end {
        "wrong_range"
    } else if let Some(ms) = [25, 100, 400].get(attempt) {
        return Ok(std::time::Duration::from_millis(*ms));
    } else {
        "budget"
    };
    Err(PluginError::detail(
        "binlog_gap",
        None,
        format!("early_eof {reason} {expected} {}", range.end),
    ))
}

fn position_error(code: &str) -> PluginError {
    err(code)
}

// An identical post-DDL schema says nothing about the old rows. For example,
// TRUNCATE and DROP/CREATE may produce no row events at all. Identifiers in
// this connector are bounded ASCII names and lower_case_table_names=0.
// Treat ambiguous mentions as unsafe, including names inside comments.
fn may_replace_rows(query: &str, database: &str, table: &str) -> bool {
    let mut drop = false;
    let mut database_ddl = false;
    let mut mentions_database = false;
    for token in query.split(|c: char| !c.is_ascii_alphanumeric() && !matches!(c, '_' | '$')) {
        if token == table {
            return true;
        }
        drop |= token.eq_ignore_ascii_case("drop");
        database_ddl |=
            token.eq_ignore_ascii_case("database") || token.eq_ignore_ascii_case("schema");
        mentions_database |= token == database;
    }
    drop && database_ddl && mentions_database
}

pub(crate) fn mysql_error(error: mysql_async::Error) -> PluginError {
    let code = match &error {
        mysql_async::Error::Server(server) if server.code == 1236 => "binlog_gap",
        mysql_async::Error::Server(server) if server.code == 1094 => "binlog_gap",
        mysql_async::Error::Server(server) if server.code == 1045 => "authentication_failed",
        mysql_async::Error::Server(server) if matches!(server.code, 1044 | 1142 | 1227) => {
            "permission_denied"
        }
        _ => "mysql_error",
    };
    PluginError::detail(code, None, bounded_message(error))
}

pub fn build_pool(profile: &ResolvedProfile, max_connections: usize) -> Result<Pool, PluginError> {
    build_config_pool(&profile.mysql, max_connections)
}

pub fn build_config_pool(
    config: &flowra_store::MySqlConfig,
    max_connections: usize,
) -> Result<Pool, PluginError> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let constraints = mysql_async::PoolConstraints::new(0, max_connections.max(2))
        .ok_or_else(|| err("invalid_pool_constraints"))?;
    let mut builder = mysql_async::OptsBuilder::default()
        .ip_or_hostname(config.host.as_str())
        .tcp_port(config.port)
        .user(Some(config.user.as_str()))
        .pass(Some(config.password.as_str()))
        .db_name(Some(config.database.as_str()))
        .prefer_socket(false)
        .tcp_nodelay(true)
        .setup(vec![
            "SET SESSION time_zone = '+00:00'",
            "SET SESSION lock_wait_timeout = 5",
        ])
        // min=0 with the driver's default zero TTL closes *every* returned
        // connection. Keep reset sessions reusable between adjacent requests,
        // while still allowing an idle connector to shrink to zero.
        .pool_opts(
            mysql_async::PoolOpts::new()
                .with_constraints(constraints)
                .with_inactive_connection_ttl(std::time::Duration::from_secs(30)),
        );
    if let Some(ca) = &config.root_ca {
        let ssl = mysql_async::SslOpts::default()
            .with_root_certs(vec![ca.clone().into()])
            .with_disable_built_in_roots(true)
            .with_danger_tls_hostname_override(config.server_name.clone());
        builder = builder.ssl_opts(Some(ssl));
    }
    // `MySqlConfig` default is VerifyFull; mysql_async defaults to preferring
    // TLS without verification when roots are not specified. Flowra requires
    // an explicit CA and server name for VerifyFull, enforced by the profile.
    if config.root_ca.is_none() && config.ssl_mode == flowra_store::MySqlSslMode::VerifyFull {
        return Err(err("ca_cert_required"));
    }
    Ok(Pool::new(builder))
}

pub async fn get_position(conn: &mut Conn) -> Result<BinlogPosition, PluginError> {
    let mut rows = conn
        .query_iter("SHOW MASTER STATUS")
        .await
        .map_err(mysql_error)?;
    let row = rows
        .next()
        .await
        .map_err(mysql_error)?
        .ok_or_else(|| position_error("binlog_unavailable"))?;
    let file = row
        .as_ref(0)
        .and_then(|value| match value {
            mysql_async::Value::Bytes(bytes) => String::from_utf8(bytes.clone()).ok(),
            _ => None,
        })
        .ok_or_else(|| position_error("binlog_unavailable"))?;
    let offset: u64 = row
        .get(1)
        .ok_or_else(|| position_error("binlog_unavailable"))?;
    if offset < 4 {
        return Err(position_error("binlog_unavailable"));
    }
    // Replicate filters would silently omit row events. Reject them.
    for index in [2, 3] {
        if let Some(value) = row.as_ref(index) {
            match value {
                mysql_async::Value::NULL => {}
                mysql_async::Value::Bytes(bytes) if bytes.is_empty() => {}
                _ => return Err(position_error("binlog_filtered")),
            }
        }
    }
    Ok(BinlogPosition::plain(file, offset))
}

pub async fn log_ranges(
    conn: &mut Conn,
    low: &BinlogPosition,
    high: &BinlogPosition,
    max_files: usize,
) -> Result<Vec<(String, u64, u64)>, PluginError> {
    if low.file == high.file && low.offset > high.offset {
        return Err(gap("head_regressed"));
    }
    let mut rows = conn
        .query_iter("SHOW BINARY LOGS")
        .await
        .map_err(mysql_error)?;
    let mut files: Vec<(String, u64)> = Vec::new();
    while let Some(row) = rows.next().await.map_err(mysql_error)? {
        let name = match row.as_ref(0) {
            Some(mysql_async::Value::Bytes(bytes)) => {
                String::from_utf8(bytes.clone()).map_err(|_| err("invalid_binlog_catalog"))?
            }
            _ => return Err(gap("catalog_name")),
        };
        let size: u64 = row.get(1).ok_or_else(|| gap("catalog_size"))?;
        if let Some(value) = row.as_ref(2)
            && !matches!(value, mysql_async::Value::NULL)
        {
            let encrypted = match value {
                mysql_async::Value::Bytes(bytes) => bytes.as_slice() == b"No",
                _ => false,
            };
            if !encrypted {
                return Err(position_error("encrypted_log_unsupported"));
            }
        }
        files.push((name, size));
    }
    let mut ranges: Vec<(String, u64, u64)> = Vec::new();
    let mut started = false;
    for (name, size) in files {
        if !started {
            if name != low.file {
                continue;
            }
            started = true;
        } else if let Some(last) = ranges.last() {
            let (prefix, number) = last
                .0
                .rsplit_once('.')
                .ok_or_else(|| gap("catalog_suffix"))?;
            let next = number
                .parse::<u64>()
                .ok()
                .and_then(|value| value.checked_add(1))
                .ok_or_else(|| gap("catalog_number"))?;
            if name != format!("{prefix}.{next:06}") {
                return Err(gap("catalog_sequence"));
            }
        }
        let start = if ranges.is_empty() { low.offset } else { 4 };
        let end = if name == high.file { high.offset } else { size };
        if start < 4 || start > end || end > size {
            return Err(gap("catalog_bounds"));
        }
        ranges.push((name.clone(), start, end));
        if name == high.file {
            return Ok(ranges);
        }
        if ranges.len() >= max_files {
            return Err(position_error("binlog_limit_exceeded"));
        }
    }
    Err(gap("file_missing"))
}

fn checksum_valid(event: &mysql_async::binlog::events::Event) -> Result<(), PluginError> {
    let Some(checksum) = event.checksum() else {
        return Ok(());
    };
    let algorithm = event
        .footer()
        .get_checksum_alg()
        .map_err(|_| err("binlog_checksum_failed"))?
        .ok_or_else(|| err("binlog_checksum_failed"))?;
    if algorithm != BinlogChecksumAlg::BINLOG_CHECKSUM_ALG_CRC32 {
        return Err(err("binlog_checksum_failed"));
    }
    if checksum != event.calc_checksum(algorithm).to_le_bytes() {
        return Err(err("binlog_checksum_failed"));
    }
    Ok(())
}

fn gtid_text(event: &mysql_async::binlog::events::GtidEvent) -> String {
    let sid = hex::encode(event.sid());
    let uuid = format!(
        "{}-{}-{}-{}-{}",
        &sid[0..8],
        &sid[8..12],
        &sid[12..16],
        &sid[16..20],
        &sid[20..32]
    );
    format!("{uuid}:{}", event.gno())
}

fn encoded_row(
    row: mysql_async::binlog::row::BinlogRow,
    schema: &TableSchema,
) -> Result<serde_json::Map<String, Json>, PluginError> {
    let row: MyRow = Row::try_from(row).map_err(|_| err("binlog_row_decode_failed"))?;
    encode_binlog_row(&row, &schema.columns)
}

struct Payload {
    data: Vec<u8>,
    codec: Option<LogCodec>,
    bytes: u64,
    rows: u64,
}

impl Payload {
    fn encode(buffer: &mut Vec<u8>, rows: u64) -> Result<Self, PluginError> {
        let bytes = buffer.len() as u64;
        if (4096..=MAX_COMPRESSED_INPUT).contains(&buffer.len()) {
            let data =
                zstd::bulk::compress(buffer, 1).map_err(|_| err("chunk_compression_failed"))?;
            if data.len() < buffer.len() {
                buffer.clear();
                return Ok(Self {
                    data,
                    codec: Some(LogCodec::ZstdV1),
                    bytes,
                    rows,
                });
            }
        }
        Ok(Self {
            data: std::mem::take(buffer),
            codec: None,
            bytes,
            rows,
        })
    }
}

#[derive(Default)]
struct UploadWindow {
    pending: Vec<Payload>,
    bytes: usize,
    completed: Vec<ObjectRef>,
}

impl UploadWindow {
    async fn drain(&mut self, store: &HandleStore) -> Result<(), PluginError> {
        // Wait for every admitted PUT, including on error. No detached writer
        // may outlive its attempt. join_all returns results in insertion order.
        let results =
            futures_util::future::join_all(self.pending.drain(..).map(|item| async move {
                let mut reference = store.put_object(ObjectKind::LogShard, &item.data).await?;
                reference.rows = item.rows;
                reference.bytes = item.bytes;
                reference.codec = item.codec;
                Ok::<_, PluginError>(reference)
            }))
            .await;
        for result in results {
            self.completed.push(result?);
        }
        self.bytes = 0;
        Ok(())
    }

    async fn push(
        &mut self,
        store: &HandleStore,
        buffer: &mut Vec<u8>,
        rows: &mut u64,
        limits: &Limits,
        first_tx: bool,
    ) -> Result<(), PluginError> {
        if buffer.is_empty() {
            return Ok(());
        }
        if self.completed.len() + self.pending.len() >= limits.max_manifest_objects {
            return Err(err("manifest_object_limit_exceeded"));
        }
        let item = Payload::encode(buffer, std::mem::take(rows))?;
        if self.bytes.saturating_add(item.data.len()) > limits.batch_bytes {
            self.drain(store).await?;
        }
        self.bytes += item.data.len();
        self.pending.push(item);
        // Probe storage serially for the first transaction. Once it succeeds
        // a backlog can use parallel PUTs within one chunk's wire budget.
        if first_tx
            || self.pending.len() >= limits.parallelism.min(8) as usize
            || self.bytes >= limits.batch_bytes
        {
            self.drain(store).await?;
        }
        Ok(())
    }
}

/// Replay committed transactions from `start` up to `end`, returning at most
/// the configured batch target. The returned position is always a committed
/// transaction boundary or `end`; no partial transaction is exposed.
pub async fn replay(
    store: &HandleStore,
    _profile: &ResolvedProfile,
    schema: &TableSchema,
    limits: &Limits,
    start: &BinlogPosition,
    end: &BinlogPosition,
    pool: &Pool,
) -> Result<ChangeBatch, PluginError> {
    replay_window(store, schema, limits, start, end, pool, false).await
}

/// Range readers can start at different times. Publishing any prefix of
/// their common log window could expose rows from a future transaction.
pub(crate) async fn replay_window(
    store: &HandleStore,
    schema: &TableSchema,
    limits: &Limits,
    start: &BinlogPosition,
    end: &BinlogPosition,
    pool: &Pool,
    complete_window: bool,
) -> Result<ChangeBatch, PluginError> {
    let mut batch = ChangeBatch {
        position: Some(start.clone()),
        window_bytes: Some(0),
        remaining_bytes: Some(0),
        ..Default::default()
    };
    if start.file == end.file && start.offset == end.offset {
        return Ok(batch);
    }
    let mut control = pool.get_conn().await.map_err(mysql_error)?;
    let ranges = log_ranges(&mut control, start, end, limits.max_binlog_files).await?;
    batch.window_bytes = ranges
        .iter()
        .try_fold(0_u64, |sum, (_, low, high)| sum.checked_add(high - low));
    if ranges.is_empty() {
        return Ok(batch);
    }

    let mut state = TxState::default();
    let mut last_position = start.clone();
    let mut committed_bytes: u64 = 0;
    let mut committed_changes: u64 = 0;
    let mut rows_buffer: Vec<u8> = Vec::new();
    let mut buffered_rows: u64 = 0;
    let mut uploads = UploadWindow::default();
    let mut target_reached = false;

    let mut unread = batch.window_bytes;
    let mut reopens = 0;
    'ranges: for (file, range_start, range_end) in ranges {
        unread = unread.and_then(|bytes| bytes.checked_sub(range_end - range_start));
        let range = Range {
            file: file.clone(),
            start: range_start,
            end: range_end,
        };
        if range.start == range.end {
            last_position = BinlogPosition::plain(range.file, range.end);
            continue;
        }
        let mut stream = open_dump(pool, &range, range.start, None).await?;
        let mut expected = range.start;
        let mut current_file = range.file.clone();
        let mut tables: HashMap<u64, mysql_async::binlog::events::TableMapEvent<'static>> =
            HashMap::new();

        loop {
            let Some(item) = stream.next().await else {
                if expected == range.end {
                    break;
                }
                let delay = reopen_delay(&state, &range, &current_file, expected, reopens)?;
                stream.close().await.map_err(dump_error)?;
                tokio::time::sleep(delay).await;
                stream = open_dump(pool, &range, expected, Some(&mut control)).await?;
                reopens += 1;
                tables.clear();
                continue;
            };
            let event = item.map_err(dump_error)?;
            if let Some(max_event) =
                (limits.max_binlog_event_bytes > 0).then_some(limits.max_binlog_event_bytes)
                && event.header().event_size() as usize > max_event
            {
                return Err(err("binlog_event_too_large"));
            }
            let log_pos = u64::from(event.header().log_pos());
            let event_size = u64::from(event.header().event_size());
            if log_pos == 0 {
                // Synthetic rotate/format events at the start of a dump carry
                // no absolute position. They must not move the cursor.
                let data = event
                    .read_data()
                    .map_err(|_| err("binlog_corrupt"))?
                    .ok_or_else(|| err("unsupported_binlog_event"))?;
                if !matches!(
                    data,
                    EventData::RotateEvent(_) | EventData::FormatDescriptionEvent(_)
                ) {
                    return Err(gap("synthetic_position"));
                }
                continue;
            }
            if log_pos != expected.saturating_add(event_size) || log_pos > range.end {
                return Err(gap("event_position"));
            }
            checksum_valid(&event)?;
            expected = log_pos;

            let data = event
                .read_data()
                .map_err(|_| err("binlog_corrupt"))?
                .ok_or_else(|| err("unsupported_binlog_event"))?;
            match data {
                EventData::RotateEvent(rotate) => {
                    // A real rotate ends the old file at `log_pos`. The next
                    // range (if any) opens the new file at position 4.
                    current_file = rotate.name().into_owned();
                    let next = rotate.position();
                    last_position = BinlogPosition::plain(current_file.clone(), log_pos);
                    if log_pos == range.end {
                        break;
                    }
                    if next < 4 {
                        return Err(gap("rotate_position"));
                    }
                    expected = next;
                }
                EventData::FormatDescriptionEvent(_)
                | EventData::PreviousGtidsEvent(_)
                | EventData::HeartbeatEvent
                | EventData::StopEvent => {}
                EventData::GtidEvent(gtid) => {
                    if state.in_tx || state.pending_gtid {
                        return Err(err("invalid_transaction"));
                    }
                    state.pending_gtid = true;
                    state.gtid = Some(gtid_text(&gtid));
                    let timestamp = gtid.immediate_commit_timestamp();
                    state.source_commit_us = (timestamp > 0).then_some(timestamp);
                }
                EventData::AnonymousGtidEvent(_) => {
                    if state.in_tx || state.pending_gtid {
                        return Err(err("invalid_transaction"));
                    }
                    state.pending_gtid = true;
                    state.gtid = None;
                }
                EventData::QueryEvent(query) => {
                    let text = query.query();
                    if text == "BEGIN" {
                        if state.in_tx {
                            return Err(err("invalid_transaction"));
                        }
                        state.in_tx = true;
                        state.pending_gtid = false;
                    } else if state.in_tx {
                        return Err(err("unsupported_binlog_statement"));
                    } else if complete_window {
                        // Even a DROP/re-create or TRUNCATE with an identical
                        // schema digest can invalidate an earlier read view.
                        return Err(err("range_ddl_detected"));
                    } else {
                        // DDL/statement event outside a row transaction. Track
                        // it by hashing the statement and re-reading schema.
                        let position = BinlogPosition {
                            file: current_file.clone(),
                            offset: log_pos,
                            gtid: state.gtid.clone(),
                        };
                        let probe = describe(&mut control, &schema.database, &schema.table, true)
                            .await
                            .map_err(|_| {
                                PluginError::detail(
                                    "schema_changed",
                                    None,
                                    format!(
                                        "DDL at {}:{} changed the tracked table",
                                        position.file, position.offset
                                    ),
                                )
                            })?;
                        let query_sha256 = flowra_store::sha256_hex(text.as_bytes());
                        if probe.digest != schema.digest
                            || may_replace_rows(&text, &schema.database, &schema.table)
                        {
                            return Err(PluginError::detail(
                                "schema_changed",
                                None,
                                format!(
                                    "DDL at {}:{} may have changed the tracked table or its contents",
                                    position.file, position.offset
                                ),
                            ));
                        }
                        batch.ddl.push(DdlEvent {
                            position: position.clone(),
                            schema: query.schema().into_owned(),
                            query_sha256,
                            schema_after_digest: Some(probe.digest),
                            affected_tracked_table: false,
                        });
                        state.pending_gtid = false;
                        state.gtid = None;
                    }
                }
                EventData::TableMapEvent(table) => {
                    if !state.in_tx {
                        return Err(err("invalid_transaction"));
                    }
                    let id = table.table_id();
                    if table.database_name().as_ref() == schema.database
                        && table.table_name().as_ref() == schema.table
                    {
                        let extractor = mysql_async::binlog::events::OptionalMetaExtractor::new(
                            table.iter_optional_meta(),
                        )
                        .map_err(|_| err("full_metadata_required"))?;
                        let names: Vec<String> = extractor
                            .iter_column_name()
                            .map(|name| {
                                name.map(|name| name.name().into_owned())
                                    .map_err(|_| err("full_metadata_required"))
                            })
                            .collect::<Result<_, _>>()?;
                        if names.len() != schema.columns.len()
                            || names
                                .iter()
                                .zip(&schema.columns)
                                .any(|(actual, expected)| actual != &expected.name)
                        {
                            return Err(err("binlog_schema_mismatch"));
                        }
                    }
                    tables.insert(id, table.into_owned());
                }
                EventData::RowsEvent(rows) => {
                    if !state.in_tx {
                        return Err(err("invalid_transaction"));
                    }
                    if matches!(rows, RowsEventData::PartialUpdateRowsEvent(_)) {
                        return Err(err("unsupported_binlog_event"));
                    }
                    let owned = rows.into_owned();
                    let table_id = owned.table_id();
                    let table = tables
                        .get(&table_id)
                        .cloned()
                        .ok_or_else(|| err("binlog_schema_mismatch"))?;
                    if table.database_name().as_ref() != schema.database
                        || table.table_name().as_ref() != schema.table
                    {
                        continue;
                    }
                    if owned.num_columns() as usize != schema.columns.len() {
                        return Err(err("binlog_schema_mismatch"));
                    }
                    let is_update = matches!(
                        owned,
                        RowsEventData::UpdateRowsEvent(_) | RowsEventData::UpdateRowsEventV1(_)
                    );
                    let is_delete = matches!(
                        owned,
                        RowsEventData::DeleteRowsEvent(_) | RowsEventData::DeleteRowsEventV1(_)
                    );
                    let is_insert = matches!(
                        owned,
                        RowsEventData::WriteRowsEvent(_) | RowsEventData::WriteRowsEventV1(_)
                    );
                    let timestamp = event.header().timestamp();
                    for pair in owned.rows(&table) {
                        let (before_row, after_row) =
                            pair.map_err(|_| err("binlog_row_decode_failed"))?;
                        let before = before_row.map(|row| encoded_row(row, schema)).transpose()?;
                        let after = after_row.map(|row| encoded_row(row, schema)).transpose()?;
                        if is_insert && before.is_some()
                            || is_delete && after.is_some()
                            || is_update && (before.is_none() || after.is_none())
                        {
                            return Err(err("incomplete_row_image"));
                        }
                        let key_map = after
                            .as_ref()
                            .or(before.as_ref())
                            .ok_or_else(|| err("incomplete_row_image"))?;
                        let key = row_key(key_map, &schema.key)?;
                        let tx_index = batch.transactions.len() as u64;
                        let record = RowChange {
                            tx: tx_index,
                            seq: state.seq,
                            timestamp,
                            primary_key: key.to_json(),
                            before,
                            after,
                        };
                        let mut line =
                            serde_json::to_vec(&record).map_err(|_| err("invalid_source_data"))?;
                        if line.len() > limits.max_row_bytes {
                            return Err(err("row_too_large"));
                        }
                        line.push(b'\n');
                        state.changes = state.changes.saturating_add(1);
                        state.bytes = state.bytes.saturating_add(line.len() as u64);
                        state.seq = state.seq.saturating_add(1);
                        if limits.max_transaction_changes > 0
                            && state.changes > limits.max_transaction_changes
                        {
                            return Err(err("binlog_transaction_quota_exceeded"));
                        }
                        if limits.max_transaction_bytes > 0
                            && state.bytes > limits.max_transaction_bytes
                        {
                            return Err(err("binlog_transaction_quota_exceeded"));
                        }
                        rows_buffer.extend_from_slice(&line);
                        buffered_rows += 1;
                        if rows_buffer.len() >= limits.batch_bytes {
                            uploads
                                .push(
                                    store,
                                    &mut rows_buffer,
                                    &mut buffered_rows,
                                    limits,
                                    batch.transactions.is_empty(),
                                )
                                .await?;
                        }
                    }
                }
                EventData::XidEvent(xid) => {
                    if !state.in_tx {
                        return Err(err("invalid_transaction"));
                    }
                    uploads
                        .push(
                            store,
                            &mut rows_buffer,
                            &mut buffered_rows,
                            limits,
                            batch.transactions.is_empty(),
                        )
                        .await?;
                    let commit = BinlogPosition {
                        file: current_file.clone(),
                        offset: log_pos,
                        gtid: state.gtid.clone(),
                    };
                    if state.changes > 0 {
                        batch.source_commit_us = state.source_commit_us;
                        let index = batch.transactions.len() as u64;
                        batch.transactions.push(TransactionManifest {
                            index,
                            xid: xid.xid.to_string(),
                            gtid: state.gtid.clone(),
                            commit: commit.clone(),
                            changes: state.changes,
                            bytes: state.bytes,
                        });
                        batch.changes = batch.changes.saturating_add(state.changes);
                        batch.bytes = batch.bytes.saturating_add(state.bytes);
                        committed_changes = batch.changes;
                        committed_bytes = batch.bytes;
                    }
                    last_position = commit;
                    state = TxState::default();
                    if !complete_window
                        && (committed_bytes >= limits.binlog_batch_bytes
                            || limits.binlog_batch_changes > 0
                                && committed_changes >= limits.binlog_batch_changes)
                    {
                        target_reached = true;
                        batch.remaining_bytes = unread
                            .and_then(|bytes| bytes.checked_add(range.end.checked_sub(log_pos)?));
                        break;
                    }
                    if log_pos == range.end {
                        break;
                    }
                }
                EventData::IntvarEvent(_)
                | EventData::RandEvent(_)
                | EventData::UserVarEvent(_)
                | EventData::RowsQueryEvent(_)
                | EventData::IgnorableEvent(_) => {}
                EventData::TransactionPayloadEvent(_) => {
                    return Err(err("binlog_transaction_compression_unsupported"));
                }
                _ => return Err(err("unsupported_binlog_event")),
            }
            if log_pos == range.end {
                last_position = BinlogPosition {
                    file: current_file.clone(),
                    offset: log_pos,
                    gtid: state.gtid.clone(),
                };
                break;
            }
        }
        // A dump may still have unread packets. Never recycle it as a SQL session.
        stream.close().await.map_err(dump_error)?;
        if target_reached {
            break 'ranges;
        }
        if expected != range.end {
            return Err(gap("range_incomplete"));
        }
        last_position = BinlogPosition::plain(range.file, range.end);
    }

    if state.in_tx || state.pending_gtid {
        return Err(err("incomplete_transaction"));
    }
    uploads.drain(store).await?;
    batch.chunks = uploads.completed;
    batch.position = Some(last_position);
    Ok(batch)
}

pub fn stats(batch: &ChangeBatch) -> ChangeStats {
    ChangeStats {
        transactions: batch.transactions.len() as u64,
        changes: batch.changes,
    }
}

#[cfg(test)]
mod tests {
    use super::{Range, TxState, may_replace_rows, reopen_delay};

    #[test]
    fn early_eof_at_verified_boundary_is_bounded_and_never_skips_a_partial_tx() {
        let range = Range {
            file: "mysql-bin.000003".into(),
            start: 2_976_694,
            end: 2_977_053,
        };
        let mut state = TxState::default();
        let retry = |tx: &TxState, index| reopen_delay(tx, &range, &range.file, range.start, index);
        for (i, ms) in [25, 100, 400].into_iter().enumerate() {
            assert_eq!(retry(&state, i).unwrap().as_millis(), ms);
        }
        assert_eq!(retry(&state, 3).unwrap_err().code, "binlog_gap");
        assert!(reopen_delay(&state, &range, "other", range.start, 0).is_err());
        assert!(reopen_delay(&state, &range, &range.file, range.start - 1, 0).is_err());
        assert!(reopen_delay(&state, &range, &range.file, range.end, 0).is_err());
        state.pending_gtid = true;
        assert!(retry(&state, 0).is_err());
        state.pending_gtid = false;
        state.in_tx = true;
        assert!(retry(&state, 0).is_err());
    }

    #[test]
    fn schema_preserving_ddl_never_silently_advances_over_row_removal() {
        for query in [
            "TRUNCATE `sales`.`orders`",
            "truncate /* comment */ table orders",
            "ALTER TABLE orders TRUNCATE PARTITION p0",
            "DROP TABLE IF EXISTS old, orders",
            "RENAME TABLE sales.orders TO sales.previous",
            "DROP SCHEMA IF EXISTS `sales`",
        ] {
            assert!(may_replace_rows(query, "sales", "orders"), "{query}");
        }
        for query in [
            "CREATE TABLE audit_orders(id INT)",
            "DROP TABLE sales.orders_old",
            "DROP DATABASE other",
        ] {
            assert!(!may_replace_rows(query, "sales", "orders"), "{query}");
        }
    }
}
