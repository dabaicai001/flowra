//! Durable checkpoints over shared snapshot storage.
//!
//! F09 adds the coordinator side of the streaming delivery contract:
//!
//! * participants report prepared source positions, operator state snapshots
//!   and sink output handles for a checkpoint;
//! * snapshots are content-addressed blobs written atomically under the shared
//!   checkpoint directory and verified by SHA-256 before any decision;
//! * once every declared participant has prepared, [`CheckpointCoordinator::resolve`]
//!   atomically records the commit decision and its manifest in SQLite;
//! * [`CheckpointCoordinator::recover`] increments the execution generation
//!   (fencing every older writer), aborts an uncommitted checkpoint and its
//!   output handles, and returns a restore plan. When a commit decision already
//!   exists it returns the pending output handles that must be committed
//!   idempotently instead of rolling back;
//! * every write must carry the current generation, so a stale task generation
//!   cannot upload snapshots, report prepares, resolve decisions or acknowledge
//!   output writes.
//!
//! The store is a local directory containing `checkpoints.sqlite` and
//! `snapshots/`. It is the local-development shared storage contract; replacing
//! it with replicated object storage / a database is a later operational
//! milestone. The engine performs no real connector or target I/O: output
//! handles are durable identifiers that a sink can use with an idempotent
//! commit. Real MySQL connectors and target writes arrive in F10-F12.

use super::EngineError;
use super::key::ShardingSpec;
use super::state::{STATE_ENCODING, StateStore};
use crate::config::valid_id;
use rusqlite::{Connection, OpenFlags, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Duration;

mod shared;
pub(crate) use shared::retention::collect_snapshots;
pub(crate) use shared::sync::{SyncBatch, SyncCommit};

pub const CHECKPOINT_FORMAT: &str = "flowra-checkpoint@1";
pub const CHECKPOINT_STORE_FILE: &str = "checkpoints.sqlite";
pub const SNAPSHOT_DIRECTORY: &str = "snapshots";
pub const MAX_CHECKPOINT_PARTICIPANTS: usize = 16;

/// Explicit opt-in for a generic, fully acknowledged checkpoint. The source
/// and destination are independently resolved from the immutable catalogue.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Migration {
    pub from_plan_id: String,
    pub to_plan_id: String,
    pub target_digest: String,
    pub generation: u64,
    pub manifest_digest: String,
}

impl Migration {
    pub(crate) fn check(
        &self,
        from: &super::CompiledPlan,
        to: &super::CompiledPlan,
    ) -> Result<(), EngineError> {
        let incompatible = || {
            error(
                "incompatible_savepoint",
                "state, sources, sharding and graph must be preserved",
            )
        };
        if self.from_plan_id == self.to_plan_id
            || from.digest == to.digest
            || self.target_digest != to.digest
            || from.task_id != to.task_id
            || from.sharding != to.sharding
            || from.edges != to.edges
            || from.outputs != to.outputs
            || from.state_identity != to.state_identity
            || from.state_encoding != to.state_encoding
            || from.state_schema_version != to.state_schema_version
            || from.state_identity_version != to.state_identity_version
            || from.nodes.len() != to.nodes.len()
        {
            return Err(incompatible());
        }
        for (a, b) in from.nodes.iter().zip(&to.nodes) {
            if a == b {
                continue;
            }
            // A changed transformation cannot reinterpret downstream keyed state.
            let (Some(left), Some(right)) = (&a.plugin, &b.plugin) else {
                return Err(incompatible());
            };
            if a.id != b.id
                || a.state_id != b.state_id
                || a.stateful
                || b.stateful
                || left.id != right.id
                || a.accepts.is_empty()
                || a.accepts != b.accepts
                || a.produces != b.produces
                || from.edges.iter().any(|e| e.from == a.id)
            {
                return Err(incompatible());
            }
        }
        Ok(())
    }
}
pub const MAX_SNAPSHOT_BYTES: usize = 256 * 1024;
pub const MAX_POSITION_BYTES: usize = 2048;
pub const MAX_OUTPUT_HANDLE_BYTES: usize = 2048;
pub const MAX_MANIFEST_BYTES: usize = 128 * 1024;
const APPLICATION_ID: i64 = 1_179_406_171;
const SCHEMA_VERSION: i64 = 1;

/// One declared checkpoint participant and the kind of evidence it prepares.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ParticipantKind {
    /// Persists a replayable source position.
    Source,
    /// Persists an operator state snapshot (keyed state, operator state and timers).
    Operator,
    /// Prepares a durable output handle for the checkpoint's write transaction.
    Sink,
}

impl ParticipantKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Source => "source",
            Self::Operator => "operator",
            Self::Sink => "sink",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Participant {
    pub id: String,
    pub kind: ParticipantKind,
}

/// Immutable plan identity a checkpointed run is pinned to.
#[derive(Clone, Debug)]
pub struct OpenRun {
    pub run_id: String,
    pub task_id: String,
    pub plan_id: String,
    pub plan_digest: String,
    pub state_identity: String,
    pub state_encoding: String,
    pub sharding: ShardingSpec,
    pub participants: Vec<Participant>,
}

/// Operator state snapshot upload for a preparing checkpoint.
#[derive(Clone, Debug)]
pub struct SnapshotUpload {
    pub run_id: String,
    pub generation: u64,
    pub checkpoint_id: u64,
    pub participant_id: String,
    pub state: Value,
}

/// Coordinator and shared-snapshot store for multiple checkpointed runs.
pub struct CheckpointCoordinator {
    root: PathBuf,
    snapshots_dir: PathBuf,
    db: Connection,
    shared: Option<shared::SharedCheckpoint>,
}

#[derive(Clone, Serialize, Deserialize)]
struct RunRow {
    run_id: String,
    task_id: String,
    plan_id: String,
    plan_digest: String,
    state_identity: String,
    state_encoding: String,
    sharding: ShardingSpec,
    participants: Vec<Participant>,
    current_generation: u64,
    last_committed_checkpoint: Option<u64>,
    created_at_ms: u64,
    updated_at_ms: u64,
}

#[derive(Clone, Serialize, Deserialize, Default)]
struct CheckpointRow {
    run_id: String,
    checkpoint_id: u64,
    generation: u64,
    state: String,
    decision: Option<String>,
    manifest_digest: Option<String>,
    manifest: Option<String>,
    created_at_ms: u64,
    decided_at_ms: Option<u64>,
}

#[derive(Clone, Serialize, Deserialize, Default)]
struct ReportRow {
    participant_id: String,
    generation: u64,
    kind: String,
    payload: String,
    created_at_ms: u64,
}

#[derive(Clone, Serialize, Deserialize, Default)]
struct HandleRow {
    handle_id: String,
    checkpoint_id: u64,
    generation: u64,
    participant_id: String,
    descriptor: String,
    state: String,
    updated_at_ms: u64,
}

#[derive(Clone, Serialize, Deserialize, Default)]
struct BlobRow {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    references: Option<u64>,
    digest: String,
    size_bytes: u64,
    state_encoding: String,
    created_at_ms: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Manifest {
    format: String,
    run_id: String,
    task_id: String,
    plan_id: String,
    plan_digest: String,
    state_identity: String,
    state_encoding: String,
    checkpoint_id: u64,
    generation: u64,
    positions: Vec<ManifestPosition>,
    snapshots: Vec<ManifestSnapshot>,
    output_handles: Vec<ManifestHandle>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ManifestPosition {
    participant_id: String,
    position: Value,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ManifestSnapshot {
    participant_id: String,
    digest: String,
    size_bytes: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ManifestHandle {
    handle_id: String,
    participant_id: String,
    descriptor: Value,
}

enum PreparedKind {
    Source(Value),
    Operator(String),
    Sink(Value),
}

fn error(code: &'static str, message: impl Into<String>) -> EngineError {
    EngineError::new(code, message)
}

fn storage_error(message: &'static str) -> EngineError {
    error("storage_error", message)
}

fn invalid_id(code: &'static str, field: &str) -> EngineError {
    error(
        code,
        format!("{field} must be 1-64 ASCII letters, digits, '.', '_' or '-'"),
    )
}

fn is_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

fn random_suffix() -> Result<String, EngineError> {
    let mut bytes = [0u8; 8];
    getrandom::fill(&mut bytes)
        .map_err(|_| error("randomness_unavailable", "randomness is unavailable"))?;
    let mut out = String::with_capacity(16);
    for byte in bytes {
        use std::fmt::Write;
        let _ = write!(&mut out, "{byte:02x}");
    }
    Ok(out)
}

fn json_bytes(value: &Value) -> Result<Vec<u8>, EngineError> {
    serde_json::to_vec(value).map_err(|_| error("invalid_value", "value is not JSON serializable"))
}

fn bounded_json(
    value: &Value,
    max: usize,
    code: &'static str,
    what: &str,
) -> Result<Vec<u8>, EngineError> {
    let bytes = json_bytes(value)?;
    if bytes.len() > max {
        return Err(error(
            code,
            format!("{what} is limited to {max} bytes of JSON"),
        ));
    }
    Ok(bytes)
}

fn read_run(row: &rusqlite::Row<'_>) -> rusqlite::Result<RunRow> {
    let sharding: String = row.get(6)?;
    let participants: String = row.get(7)?;
    let sharding: ShardingSpec =
        serde_json::from_str(&sharding).map_err(|_| rusqlite::Error::InvalidQuery)?;
    let participants: Vec<Participant> =
        serde_json::from_str(&participants).map_err(|_| rusqlite::Error::InvalidQuery)?;
    Ok(RunRow {
        run_id: row.get(0)?,
        task_id: row.get(1)?,
        plan_id: row.get(2)?,
        plan_digest: row.get(3)?,
        state_identity: row.get(4)?,
        state_encoding: row.get(5)?,
        sharding,
        participants,
        current_generation: row.get::<_, i64>(8)?.max(0) as u64,
        last_committed_checkpoint: row
            .get::<_, Option<i64>>(9)?
            .map(|value| value.max(0) as u64),
        created_at_ms: row.get::<_, i64>(10)?.max(0) as u64,
        updated_at_ms: row.get::<_, i64>(11)?.max(0) as u64,
    })
}

fn load_run(conn: &Connection, run_id: &str) -> Result<Option<RunRow>, EngineError> {
    conn.query_row(
        "SELECT run_id, task_id, plan_id, plan_digest, state_identity, state_encoding,
                sharding, participants, current_generation, last_committed_checkpoint,
                created_at_ms, updated_at_ms
         FROM checkpoint_runs WHERE run_id=?1",
        [run_id],
        read_run,
    )
    .optional()
    .map_err(|_| storage_error("cannot read checkpoint runs"))
}

fn read_checkpoint(row: &rusqlite::Row<'_>) -> rusqlite::Result<CheckpointRow> {
    Ok(CheckpointRow {
        run_id: row.get(0)?,
        checkpoint_id: row.get::<_, i64>(1)?.max(0) as u64,
        generation: row.get::<_, i64>(2)?.max(0) as u64,
        state: row.get(3)?,
        decision: row.get(4)?,
        manifest_digest: row.get(5)?,
        manifest: row.get(6)?,
        created_at_ms: row.get::<_, i64>(7)?.max(0) as u64,
        decided_at_ms: row
            .get::<_, Option<i64>>(8)?
            .map(|value| value.max(0) as u64),
    })
}

fn load_checkpoint(
    conn: &Connection,
    run_id: &str,
    checkpoint_id: u64,
) -> Result<Option<CheckpointRow>, EngineError> {
    conn.query_row(
        "SELECT run_id, checkpoint_id, generation, state, decision, manifest_digest,
                manifest, created_at_ms, decided_at_ms
         FROM checkpoints WHERE run_id=?1 AND checkpoint_id=?2",
        params![run_id, checkpoint_id as i64],
        read_checkpoint,
    )
    .optional()
    .map_err(|_| storage_error("cannot read checkpoints"))
}

fn read_handles(conn: &Connection, run_id: &str) -> Result<Vec<HandleRow>, EngineError> {
    let mut statement = conn
        .prepare(
            "SELECT handle_id, checkpoint_id, generation, participant_id, descriptor, state, updated_at_ms
             FROM output_handles WHERE run_id=?1 ORDER BY checkpoint_id ASC, handle_id ASC",
        )
        .map_err(|_| storage_error("cannot read output handles"))?;
    let rows = statement
        .query_map([run_id], |row| {
            Ok(HandleRow {
                handle_id: row.get(0)?,
                checkpoint_id: row.get::<_, i64>(1)?.max(0) as u64,
                generation: row.get::<_, i64>(2)?.max(0) as u64,
                participant_id: row.get(3)?,
                descriptor: row.get(4)?,
                state: row.get(5)?,
                updated_at_ms: row.get::<_, i64>(6)?.max(0) as u64,
            })
        })
        .map_err(|_| storage_error("cannot read output handles"))?;
    let mut handles = Vec::new();
    for row in rows {
        handles.push(row.map_err(|_| storage_error("cannot read output handles"))?);
    }
    Ok(handles)
}

fn handle_value(row: &HandleRow, state: &str, updated_at_ms: u64) -> Value {
    let descriptor: Value = serde_json::from_str(&row.descriptor).unwrap_or(Value::Null);
    json!({
        "handleId": row.handle_id,
        "participantId": row.participant_id,
        "checkpointId": row.checkpoint_id,
        "generation": row.generation,
        "state": state,
        "descriptor": descriptor,
        "updatedAtMs": updated_at_ms,
    })
}

fn handle_row_value(row: &HandleRow) -> Value {
    handle_value(row, &row.state, row.updated_at_ms)
}

fn load_blob(conn: &Connection, digest: &str) -> Result<Option<BlobRow>, EngineError> {
    conn.query_row(
        "SELECT digest, size_bytes, state_encoding, created_at_ms
         FROM snapshot_blobs WHERE digest=?1",
        [digest],
        |row| {
            Ok(BlobRow {
                references: None,
                digest: row.get(0)?,
                size_bytes: row.get::<_, i64>(1)?.max(0) as u64,
                state_encoding: row.get(2)?,
                created_at_ms: row.get::<_, i64>(3)?.max(0) as u64,
            })
        },
    )
    .optional()
    .map_err(|_| storage_error("cannot read snapshots"))
}

/// Versioned checkpoint engine defaults and bounds exposed through capability
/// discovery so clients do not hardcode them.
pub fn checkpoint_defaults() -> Value {
    json!({
        "format": CHECKPOINT_FORMAT,
        "stateEncoding": STATE_ENCODING,
        "storeFile": CHECKPOINT_STORE_FILE,
        "snapshotDirectory": SNAPSHOT_DIRECTORY,
        "limits": {
            "maxParticipants": MAX_CHECKPOINT_PARTICIPANTS,
            "maxSnapshotBytes": MAX_SNAPSHOT_BYTES,
            "maxPositionBytes": MAX_POSITION_BYTES,
            "maxOutputHandleBytes": MAX_OUTPUT_HANDLE_BYTES,
            "maxManifestBytes": MAX_MANIFEST_BYTES,
        },
    })
}

fn ensure_generation(run: &RunRow, generation: u64) -> Result<(), EngineError> {
    if generation == 0 {
        return Err(error(
            "invalid_generation",
            "execution generations start at 1",
        ));
    }
    if generation < run.current_generation {
        return Err(error(
            "stale_generation",
            format!(
                "generation {generation} is fenced; current generation is {}",
                run.current_generation
            ),
        ));
    }
    if generation > run.current_generation {
        return Err(error(
            "generation_mismatch",
            format!(
                "generation {generation} is ahead of current generation {}",
                run.current_generation
            ),
        ));
    }
    Ok(())
}

fn participant<'a>(run: &'a RunRow, participant_id: &str) -> Result<&'a Participant, EngineError> {
    run.participants
        .iter()
        .find(|participant| participant.id == participant_id)
        .ok_or_else(|| {
            error(
                "unknown_participant",
                format!(
                    "participant '{participant_id}' is not declared for run '{}'",
                    run.run_id
                ),
            )
        })
}

fn ensure_kind(participant: &Participant, expected: ParticipantKind) -> Result<(), EngineError> {
    if participant.kind != expected {
        return Err(error(
            "participant_kind_mismatch",
            format!(
                "participant '{}' is a {} participant, not a {} participant",
                participant.id,
                participant.kind.as_str(),
                expected.as_str()
            ),
        ));
    }
    Ok(())
}

fn handle_id_for(run_id: &str, checkpoint_id: u64, participant_id: &str) -> String {
    format!("{run_id}:{checkpoint_id}:{participant_id}")
}

impl CheckpointCoordinator {
    /// Open (or initialize) the shared checkpoint directory.
    pub fn open(root: impl AsRef<Path>) -> Result<Self, EngineError> {
        let root = root.as_ref().to_path_buf();
        fs::create_dir_all(&root)
            .map_err(|_| storage_error("cannot create checkpoint directory"))?;
        let snapshots_dir = root.join(SNAPSHOT_DIRECTORY);
        fs::create_dir_all(&snapshots_dir)
            .map_err(|_| storage_error("cannot create snapshot directory"))?;
        let db = Connection::open_with_flags(
            root.join(CHECKPOINT_STORE_FILE),
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE,
        )
        .map_err(|_| storage_error("cannot open checkpoint store"))?;
        db.busy_timeout(Duration::from_secs(5))
            .map_err(|_| storage_error("checkpoint store timeout setup failed"))?;
        let _: String = db
            .query_row("PRAGMA journal_mode=WAL", [], |row| row.get(0))
            .map_err(|_| storage_error("checkpoint store WAL setup failed"))?;
        db.execute_batch("PRAGMA synchronous=FULL;")
            .map_err(|_| storage_error("checkpoint store setup failed"))?;
        let version: i64 = db
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .map_err(|_| storage_error("invalid checkpoint store"))?;
        let app: i64 = db
            .query_row("PRAGMA application_id", [], |row| row.get(0))
            .map_err(|_| storage_error("invalid checkpoint store"))?;
        match (version, app) {
            (0, 0) => {
                let count: i64 = db
                    .query_row("SELECT count(*) FROM sqlite_schema", [], |row| row.get(0))
                    .map_err(|_| storage_error("invalid checkpoint store"))?;
                if count != 0 {
                    return Err(storage_error("unexpected checkpoint store schema"));
                }
                db.execute_batch(
                    "BEGIN IMMEDIATE;
                    CREATE TABLE checkpoint_runs (
                        run_id TEXT PRIMARY KEY,
                        task_id TEXT NOT NULL,
                        plan_id TEXT NOT NULL,
                        plan_digest TEXT NOT NULL,
                        state_identity TEXT NOT NULL,
                        state_encoding TEXT NOT NULL,
                        sharding TEXT NOT NULL,
                        participants TEXT NOT NULL,
                        current_generation INTEGER NOT NULL,
                        last_committed_checkpoint INTEGER,
                        created_at_ms INTEGER NOT NULL,
                        updated_at_ms INTEGER NOT NULL
                    );
                    CREATE TABLE checkpoints (
                        run_id TEXT NOT NULL,
                        checkpoint_id INTEGER NOT NULL,
                        generation INTEGER NOT NULL,
                        state TEXT NOT NULL,
                        decision TEXT,
                        manifest_digest TEXT,
                        manifest TEXT,
                        created_at_ms INTEGER NOT NULL,
                        decided_at_ms INTEGER,
                        PRIMARY KEY (run_id, checkpoint_id)
                    );
                    CREATE TABLE reports (
                        run_id TEXT NOT NULL,
                        checkpoint_id INTEGER NOT NULL,
                        participant_id TEXT NOT NULL,
                        generation INTEGER NOT NULL,
                        kind TEXT NOT NULL,
                        payload TEXT NOT NULL,
                        created_at_ms INTEGER NOT NULL,
                        PRIMARY KEY (run_id, checkpoint_id, participant_id)
                    );
                    CREATE TABLE snapshot_blobs (
                        digest TEXT PRIMARY KEY,
                        size_bytes INTEGER NOT NULL,
                        state_encoding TEXT NOT NULL,
                        created_at_ms INTEGER NOT NULL
                    );
                    CREATE TABLE snapshot_uploads (
                        run_id TEXT NOT NULL,
                        checkpoint_id INTEGER NOT NULL,
                        generation INTEGER NOT NULL,
                        participant_id TEXT NOT NULL,
                        digest TEXT NOT NULL,
                        created_at_ms INTEGER NOT NULL,
                        PRIMARY KEY (run_id, checkpoint_id, participant_id)
                    );
                    CREATE TABLE output_handles (
                        run_id TEXT NOT NULL,
                        handle_id TEXT NOT NULL,
                        checkpoint_id INTEGER NOT NULL,
                        generation INTEGER NOT NULL,
                        participant_id TEXT NOT NULL,
                        descriptor TEXT NOT NULL,
                        state TEXT NOT NULL,
                        updated_at_ms INTEGER NOT NULL,
                        PRIMARY KEY (run_id, handle_id)
                    );
                    CREATE INDEX output_handles_state ON output_handles(run_id, state);
                    PRAGMA application_id=1179406171;
                    PRAGMA user_version=1;
                    COMMIT;",
                )
                .map_err(|_| storage_error("cannot initialize checkpoint store"))?;
            }
            (SCHEMA_VERSION, APPLICATION_ID) => {}
            _ => return Err(storage_error("unsupported checkpoint store version")),
        }
        let coordinator = Self {
            root,
            snapshots_dir,
            db,
            shared: None,
        };
        // Leftover temporary files from an interrupted upload are never
        // visible as snapshots; clean them when the store is opened.
        let _ = prune_temp_files(&coordinator.snapshots_dir);
        Ok(coordinator)
    }

    pub(crate) fn open_shared(
        backend: std::sync::Arc<crate::storage::SharedBackend>,
        cache_dir: PathBuf,
    ) -> Result<Self, EngineError> {
        let root = cache_dir;
        fs::create_dir_all(&root)
            .map_err(|_| storage_error("cannot create checkpoint cache directory"))?;
        let snapshots_dir = root.join(SNAPSHOT_DIRECTORY);
        fs::create_dir_all(&snapshots_dir)
            .map_err(|_| storage_error("cannot create checkpoint cache directory"))?;
        let db = Connection::open_in_memory()
            .map_err(|_| storage_error("cannot initialize checkpoint handle"))?;
        Ok(Self {
            root,
            snapshots_dir,
            db,
            shared: Some(shared::SharedCheckpoint::new(backend)),
        })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn snapshot_directory(&self) -> &Path {
        &self.snapshots_dir
    }

    fn transaction(&mut self) -> Result<rusqlite::Transaction<'_>, EngineError> {
        self.db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| storage_error("cannot begin checkpoint transaction"))
    }

    fn snapshot_path(&self, digest: &str) -> PathBuf {
        self.snapshots_dir.join(format!("{digest}.json"))
    }

    fn ensure_blob_file(&self, digest: &str, bytes: &[u8]) -> Result<bool, EngineError> {
        let path = self.snapshot_path(digest);
        match fs::read(&path) {
            Ok(existing) => {
                if existing.len() != bytes.len() || sha256_hex(&existing) != digest {
                    return Err(error(
                        "snapshot_corrupt",
                        format!("snapshot {digest} on shared storage does not match its digest"),
                    ));
                }
                return Ok(false);
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => return Err(storage_error("cannot read shared snapshot storage")),
        }
        let temporary =
            self.snapshots_dir
                .join(format!(".tmp-{}-{}", std::process::id(), random_suffix()?));
        let write_result = (|| -> Result<(), std::io::Error> {
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&temporary)?;
            file.write_all(bytes)?;
            file.sync_all()?;
            drop(file);
            fs::rename(&temporary, &path)?;
            #[cfg(unix)]
            if let Ok(directory) = std::fs::File::open(&self.snapshots_dir) {
                let _ = directory.sync_all();
            }
            Ok(())
        })();
        match write_result {
            Ok(()) => Ok(true),
            Err(_) => {
                let _ = fs::remove_file(&temporary);
                // A concurrent writer may have published the same immutable
                // blob first; verify it instead of overwriting or failing.
                if path.exists()
                    && fs::read(&path).is_ok_and(|existing| {
                        existing.len() == bytes.len() && sha256_hex(&existing) == digest
                    })
                {
                    return Ok(false);
                }
                Err(storage_error("cannot write shared snapshot"))
            }
        }
    }

    fn verify_blob(&self, digest: &str, expected_size: u64) -> Result<Vec<u8>, EngineError> {
        if !is_digest(digest) {
            return Err(error("snapshot_corrupt", "snapshot digest is malformed"));
        }
        let path = self.snapshot_path(digest);
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(io_error) if io_error.kind() == std::io::ErrorKind::NotFound => {
                return Err(error(
                    "snapshot_missing",
                    format!("snapshot {digest} is missing from shared storage"),
                ));
            }
            Err(_) => return Err(storage_error("cannot read shared snapshot storage")),
        };
        if bytes.len() as u64 != expected_size || sha256_hex(&bytes) != digest {
            return Err(error(
                "snapshot_corrupt",
                format!("snapshot {digest} on shared storage does not match its digest"),
            ));
        }
        Ok(bytes)
    }

    fn remove_unreferenced_blob(&self, digest: &str) {
        let referenced: i64 = self
            .db
            .query_row(
                "SELECT count(*) FROM snapshot_uploads WHERE digest=?1",
                [digest],
                |row| row.get(0),
            )
            .unwrap_or(1);
        if referenced == 0 {
            let _ = self
                .db
                .execute("DELETE FROM snapshot_blobs WHERE digest=?1", [digest]);
            let _ = fs::remove_file(self.snapshot_path(digest));
        }
    }

    // ------------------------------------------------------------------
    // Runs
    // ------------------------------------------------------------------

    /// Open a checkpointed run pinned to an immutable plan version and a
    /// declared participant set. Repeating the identical request returns the
    /// existing run (`created=false`); changing any pinned field conflicts.
    pub fn open_run(&mut self, spec: OpenRun, now_ms: u64) -> Result<(Value, bool), EngineError> {
        if let Some(shared) = &self.shared {
            return shared.open_run(spec, now_ms);
        }
        if !valid_id(&spec.run_id) {
            return Err(invalid_id("invalid_run_id", "runId"));
        }
        if !valid_id(&spec.task_id) {
            return Err(invalid_id("invalid_task_id", "taskId"));
        }
        if spec.plan_id.is_empty() || spec.plan_id.len() > 96 {
            return Err(error("invalid_plan_id", "planId must be 1-96 characters"));
        }
        if !is_digest(&spec.plan_digest) {
            return Err(error(
                "invalid_plan_digest",
                "planDigest must be 64 lowercase hex characters",
            ));
        }
        if !is_digest(&spec.state_identity) {
            return Err(error(
                "invalid_state_identity",
                "stateIdentity must be 64 lowercase hex characters",
            ));
        }
        if spec.state_encoding != STATE_ENCODING {
            return Err(error(
                "unsupported_state_encoding",
                format!(
                    "state encoding '{}' is not supported; expected {STATE_ENCODING}",
                    spec.state_encoding
                ),
            ));
        }
        spec.sharding
            .check()
            .map_err(|error| EngineError::new("invalid_sharding", error.message))?;
        if spec.participants.is_empty() || spec.participants.len() > MAX_CHECKPOINT_PARTICIPANTS {
            return Err(error(
                "invalid_participants",
                format!(
                    "a checkpoint run declares between 1 and {MAX_CHECKPOINT_PARTICIPANTS} participants"
                ),
            ));
        }
        let mut participants = spec.participants.clone();
        participants.sort_by(|left, right| left.id.cmp(&right.id));
        let mut seen = std::collections::BTreeSet::new();
        for participant in &participants {
            if !valid_id(&participant.id) {
                return Err(invalid_id("invalid_participant", "participant id"));
            }
            if !seen.insert(participant.id.as_str()) {
                return Err(error(
                    "invalid_participants",
                    format!(
                        "participant '{}' is declared more than once",
                        participant.id
                    ),
                ));
            }
        }
        let sharding_text = serde_json::to_string(&spec.sharding)
            .map_err(|_| storage_error("cannot encode sharding"))?;
        let participants_text = serde_json::to_string(&participants)
            .map_err(|_| storage_error("cannot encode participants"))?;
        let created = {
            let tx = self.transaction()?;
            if let Some(existing) = load_run(&tx, &spec.run_id)? {
                let same = existing.task_id == spec.task_id
                    && existing.plan_id == spec.plan_id
                    && existing.plan_digest == spec.plan_digest
                    && existing.state_identity == spec.state_identity
                    && existing.state_encoding == spec.state_encoding
                    && existing.sharding == spec.sharding
                    && existing.participants == participants;
                if !same {
                    return Err(error(
                        "run_conflict",
                        format!(
                            "checkpoint run '{}' is already pinned to a different plan or participant set",
                            spec.run_id
                        ),
                    ));
                }
                false
            } else {
                tx.execute(
                    "INSERT INTO checkpoint_runs(run_id, task_id, plan_id, plan_digest,
                        state_identity, state_encoding, sharding, participants,
                        current_generation, last_committed_checkpoint, created_at_ms, updated_at_ms)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 1, NULL, ?9, ?10)",
                    params![
                        spec.run_id,
                        spec.task_id,
                        spec.plan_id,
                        spec.plan_digest,
                        spec.state_identity,
                        spec.state_encoding,
                        sharding_text,
                        participants_text,
                        now_ms as i64,
                        now_ms as i64,
                    ],
                )
                .map_err(|_| storage_error("cannot store checkpoint run"))?;
                tx.commit()
                    .map_err(|_| storage_error("cannot commit checkpoint run"))?;
                true
            }
        };
        let detail = self.run_detail(&spec.run_id)?;
        Ok((detail, created))
    }

    fn run_state_info(&self, run: &RunRow) -> Result<(String, Option<u64>, usize), EngineError> {
        let active = self
            .db
            .query_row(
                "SELECT checkpoint_id FROM checkpoints
                 WHERE run_id=?1 AND state='preparing'
                 ORDER BY checkpoint_id DESC LIMIT 1",
                [&run.run_id],
                |row| row.get::<_, i64>(0),
            )
            .optional()
            .map_err(|_| storage_error("cannot read checkpoints"))?;
        let active_checkpoint = active.map(|value| value.max(0) as u64);
        let pending_handles: i64 = self
            .db
            .query_row(
                "SELECT count(*) FROM output_handles WHERE run_id=?1 AND state='commit_pending'",
                [&run.run_id],
                |row| row.get(0),
            )
            .map_err(|_| storage_error("cannot read output handles"))?;
        let state = if let Some(checkpoint_id) = active_checkpoint {
            let prepared: i64 = self
                .db
                .query_row(
                    "SELECT count(*) FROM reports WHERE run_id=?1 AND checkpoint_id=?2",
                    params![run.run_id, checkpoint_id as i64],
                    |row| row.get(0),
                )
                .map_err(|_| storage_error("cannot read checkpoint reports"))?;
            if prepared as usize >= run.participants.len() {
                "Prepared"
            } else {
                "Preparing"
            }
        } else if pending_handles > 0 {
            "Committing"
        } else {
            "Ready"
        };
        Ok((
            state.to_owned(),
            active_checkpoint,
            pending_handles.max(0) as usize,
        ))
    }

    fn run_summary_value(&self, run: &RunRow) -> Result<Value, EngineError> {
        let (state, _, _) = self.run_state_info(run)?;
        let checkpoint_count: i64 = self
            .db
            .query_row(
                "SELECT count(*) FROM checkpoints WHERE run_id=?1",
                [&run.run_id],
                |row| row.get(0),
            )
            .map_err(|_| storage_error("cannot read checkpoints"))?;
        Ok(json!({
            "runId": run.run_id,
            "taskId": run.task_id,
            "planId": run.plan_id,
            "planDigest": run.plan_digest,
            "stateIdentity": run.state_identity,
            "stateEncoding": run.state_encoding,
            "sharding": run.sharding,
            "currentGeneration": run.current_generation,
            "lastCommittedCheckpoint": run.last_committed_checkpoint,
            "state": state,
            "checkpointCount": checkpoint_count.max(0),
            "createdAtMs": run.created_at_ms,
            "updatedAtMs": run.updated_at_ms,
        }))
    }

    pub fn run_detail(&self, run_id: &str) -> Result<Value, EngineError> {
        if let Some(shared) = &self.shared {
            return shared.run_detail(run_id);
        }
        let run = load_run(&self.db, run_id)?.ok_or_else(|| {
            error(
                "run_not_found",
                format!("checkpoint run '{run_id}' does not exist"),
            )
        })?;
        let mut value = self.run_summary_value(&run)?;
        let (_, active_checkpoint, pending_handles) = self.run_state_info(&run)?;
        value["participants"] = json!(run.participants);
        value["activeCheckpoint"] = json!(active_checkpoint);
        value["pendingOutputHandles"] = json!(pending_handles);
        Ok(value)
    }

    pub fn list_runs(
        &self,
        limit: usize,
        offset: usize,
    ) -> Result<(Vec<Value>, bool), EngineError> {
        if let Some(shared) = &self.shared {
            return shared.list_runs(limit, offset);
        }
        let mut statement = self
            .db
            .prepare(
                "SELECT run_id, task_id, plan_id, plan_digest, state_identity, state_encoding,
                        sharding, participants, current_generation, last_committed_checkpoint,
                        created_at_ms, updated_at_ms
                 FROM checkpoint_runs ORDER BY run_id ASC LIMIT ?1 OFFSET ?2",
            )
            .map_err(|_| storage_error("cannot read checkpoint runs"))?;
        let rows = statement
            .query_map(params![(limit + 1) as i64, offset as i64], read_run)
            .map_err(|_| storage_error("cannot read checkpoint runs"))?;
        let mut runs = Vec::new();
        for row in rows {
            runs.push(row.map_err(|_| storage_error("cannot read checkpoint runs"))?);
        }
        let has_more = runs.len() > limit;
        runs.truncate(limit);
        let mut items = Vec::with_capacity(runs.len());
        for run in &runs {
            items.push(self.run_summary_value(run)?);
        }
        Ok((items, has_more))
    }

    // ------------------------------------------------------------------
    // Checkpoint preparation
    // ------------------------------------------------------------------

    /// Start the next checkpoint for `run` in the current generation.
    pub fn start_checkpoint(
        &mut self,
        run_id: &str,
        generation: u64,
        now_ms: u64,
    ) -> Result<Value, EngineError> {
        if let Some(shared) = &self.shared {
            return shared.start_checkpoint(run_id, generation, now_ms);
        }
        if !valid_id(run_id) {
            return Err(invalid_id("invalid_run_id", "runId"));
        }
        let checkpoint_id = {
            let tx = self.transaction()?;
            let run = load_run(&tx, run_id)?.ok_or_else(|| {
                error(
                    "run_not_found",
                    format!("checkpoint run '{run_id}' does not exist"),
                )
            })?;
            ensure_generation(&run, generation)?;
            if let Some(active) = tx
                .query_row(
                    "SELECT checkpoint_id FROM checkpoints
                     WHERE run_id=?1 AND state='preparing'
                     ORDER BY checkpoint_id DESC LIMIT 1",
                    [run_id],
                    |row| row.get::<_, i64>(0),
                )
                .optional()
                .map_err(|_| storage_error("cannot read checkpoints"))?
            {
                return Err(error(
                    "checkpoint_in_progress",
                    format!("checkpoint {active} is still preparing; resolve or recover it first"),
                ));
            }
            let pending: Option<String> = tx
                .query_row(
                    "SELECT handle_id FROM output_handles
                     WHERE run_id=?1 AND state='commit_pending' LIMIT 1",
                    [run_id],
                    |row| row.get(0),
                )
                .optional()
                .map_err(|_| storage_error("cannot read output handles"))?;
            if let Some(handle_id) = pending {
                return Err(error(
                    "outputs_pending",
                    format!(
                        "output handle '{handle_id}' still awaits an idempotent commit acknowledgement"
                    ),
                ));
            }
            let next: i64 = tx
                .query_row(
                    "SELECT COALESCE(MAX(checkpoint_id), 0) + 1 FROM checkpoints WHERE run_id=?1",
                    [run_id],
                    |row| row.get(0),
                )
                .map_err(|_| storage_error("cannot read checkpoints"))?;
            let checkpoint_id = next.max(1) as u64;
            tx.execute(
                "INSERT INTO checkpoints(run_id, checkpoint_id, generation, state,
                    decision, manifest_digest, manifest, created_at_ms, decided_at_ms)
                 VALUES (?1, ?2, ?3, 'preparing', NULL, NULL, NULL, ?4, NULL)",
                params![
                    run_id,
                    checkpoint_id as i64,
                    generation as i64,
                    now_ms as i64
                ],
            )
            .map_err(|_| storage_error("cannot store checkpoint"))?;
            tx.execute(
                "UPDATE checkpoint_runs SET updated_at_ms=?1 WHERE run_id=?2",
                params![now_ms as i64, run_id],
            )
            .map_err(|_| storage_error("cannot update checkpoint run"))?;
            tx.commit()
                .map_err(|_| storage_error("cannot commit checkpoint start"))?;
            checkpoint_id
        };
        self.checkpoint_detail(run_id, checkpoint_id)
    }

    fn validate_preparing_checkpoint(
        &self,
        run_id: &str,
        generation: u64,
        checkpoint_id: u64,
        participant_id: &str,
        expected_kind: ParticipantKind,
    ) -> Result<(RunRow, CheckpointRow), EngineError> {
        if !valid_id(run_id) {
            return Err(invalid_id("invalid_run_id", "runId"));
        }
        if !valid_id(participant_id) {
            return Err(invalid_id("invalid_participant", "participantId"));
        }
        let run = load_run(&self.db, run_id)?.ok_or_else(|| {
            error(
                "run_not_found",
                format!("checkpoint run '{run_id}' does not exist"),
            )
        })?;
        ensure_generation(&run, generation)?;
        let declared = participant(&run, participant_id)?;
        ensure_kind(declared, expected_kind)?;
        let checkpoint = load_checkpoint(&self.db, run_id, checkpoint_id)?.ok_or_else(|| {
            error(
                "checkpoint_not_found",
                format!("checkpoint '{run_id}@{checkpoint_id}' does not exist"),
            )
        })?;
        if checkpoint.generation != generation {
            return Err(error(
                "stale_generation",
                format!(
                    "checkpoint {checkpoint_id} belongs to generation {}, current generation is {generation}",
                    checkpoint.generation
                ),
            ));
        }
        if checkpoint.state != "preparing" {
            return Err(error(
                "checkpoint_closed",
                format!("checkpoint {checkpoint_id} is already {}", checkpoint.state),
            ));
        }
        Ok((run, checkpoint))
    }

    /// Upload and persist an operator's state snapshot for a preparing
    /// checkpoint. The snapshot must be a strict `flowra-state@1` document and
    /// fits [`MAX_SNAPSHOT_BYTES`]. Identical retries are idempotent.
    pub fn upload_snapshot(
        &mut self,
        upload: SnapshotUpload,
        now_ms: u64,
    ) -> Result<(Value, bool), EngineError> {
        if let Some(shared) = &self.shared {
            return shared.upload_snapshot(upload, now_ms);
        }
        let restored = StateStore::restore(&upload.state).map_err(|error| {
            EngineError::new(
                error.code,
                format!("operator state snapshot is invalid: {}", error.message),
            )
        })?;
        let canonical = restored.snapshot();
        let bytes = bounded_json(
            &canonical,
            MAX_SNAPSHOT_BYTES,
            "snapshot_too_large",
            "one operator state snapshot",
        )?;
        let digest = sha256_hex(&bytes);
        let size_bytes = bytes.len() as u64;
        let (_, _) = self.validate_preparing_checkpoint(
            &upload.run_id,
            upload.generation,
            upload.checkpoint_id,
            &upload.participant_id,
            ParticipantKind::Operator,
        )?;
        let existing: Option<(String, i64)> = self
            .db
            .query_row(
                "SELECT digest, created_at_ms FROM snapshot_uploads
                 WHERE run_id=?1 AND checkpoint_id=?2 AND participant_id=?3",
                params![
                    upload.run_id,
                    upload.checkpoint_id as i64,
                    upload.participant_id
                ],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(|_| storage_error("cannot read snapshots"))?;
        if let Some((existing_digest, created_at_ms)) = existing {
            if existing_digest != digest {
                return Err(error(
                    "snapshot_conflict",
                    format!(
                        "participant '{}' already uploaded snapshot {existing_digest} for checkpoint {}",
                        upload.participant_id, upload.checkpoint_id
                    ),
                ));
            }
            let value = json!({
                "snapshotId": digest,
                "digest": digest,
                "sizeBytes": size_bytes,
                "stateEncoding": STATE_ENCODING,
                "createdAtMs": created_at_ms.max(0) as u64,
                "created": false,
            });
            return Ok((value, false));
        }
        let blob_written = self.ensure_blob_file(&digest, &bytes)?;
        let result = self.finish_snapshot_upload(&upload, &digest, size_bytes, now_ms);
        match result {
            Ok(created) => {
                let value = json!({
                    "snapshotId": digest,
                    "digest": digest,
                    "sizeBytes": size_bytes,
                    "stateEncoding": STATE_ENCODING,
                    "createdAtMs": now_ms,
                    "created": created,
                });
                Ok((value, created))
            }
            Err(error) => {
                if blob_written {
                    self.remove_unreferenced_blob(&digest);
                }
                Err(error)
            }
        }
    }

    fn finish_snapshot_upload(
        &mut self,
        upload: &SnapshotUpload,
        digest: &str,
        size_bytes: u64,
        now_ms: u64,
    ) -> Result<bool, EngineError> {
        let tx = self.transaction()?;
        let run = load_run(&tx, &upload.run_id)?.ok_or_else(|| {
            error(
                "run_not_found",
                format!("checkpoint run '{}' does not exist", upload.run_id),
            )
        })?;
        ensure_generation(&run, upload.generation)?;
        let declared = participant(&run, &upload.participant_id)?;
        ensure_kind(declared, ParticipantKind::Operator)?;
        let checkpoint =
            load_checkpoint(&tx, &upload.run_id, upload.checkpoint_id)?.ok_or_else(|| {
                error(
                    "checkpoint_not_found",
                    format!(
                        "checkpoint '{}@{}' does not exist",
                        upload.run_id, upload.checkpoint_id
                    ),
                )
            })?;
        if checkpoint.generation != upload.generation {
            return Err(error(
                "stale_generation",
                format!(
                    "checkpoint {} belongs to generation {}",
                    upload.checkpoint_id, checkpoint.generation
                ),
            ));
        }
        if checkpoint.state != "preparing" {
            return Err(error(
                "checkpoint_closed",
                format!(
                    "checkpoint {} is already {}",
                    upload.checkpoint_id, checkpoint.state
                ),
            ));
        }
        let existing: Option<String> = tx
            .query_row(
                "SELECT digest FROM snapshot_uploads
                 WHERE run_id=?1 AND checkpoint_id=?2 AND participant_id=?3",
                params![
                    upload.run_id,
                    upload.checkpoint_id as i64,
                    upload.participant_id
                ],
                |row| row.get(0),
            )
            .optional()
            .map_err(|_| storage_error("cannot read snapshots"))?;
        if let Some(existing_digest) = existing {
            if existing_digest != digest {
                return Err(error(
                    "snapshot_conflict",
                    format!(
                        "participant '{}' already uploaded a different snapshot",
                        upload.participant_id
                    ),
                ));
            }
            tx.commit()
                .map_err(|_| storage_error("cannot commit snapshot upload"))?;
            return Ok(false);
        }
        let existing_blob = load_blob(&tx, digest)?;
        if let Some(blob) = existing_blob {
            if blob.size_bytes != size_bytes || blob.state_encoding != STATE_ENCODING {
                return Err(error(
                    "snapshot_corrupt",
                    "stored snapshot metadata does not match its digest",
                ));
            }
        } else {
            tx.execute(
                "INSERT INTO snapshot_blobs(digest, size_bytes, state_encoding, created_at_ms)
                 VALUES (?1, ?2, ?3, ?4)",
                params![digest, size_bytes as i64, STATE_ENCODING, now_ms as i64],
            )
            .map_err(|_| storage_error("cannot store snapshot metadata"))?;
        }
        tx.execute(
            "INSERT INTO snapshot_uploads(run_id, checkpoint_id, generation, participant_id, digest, created_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                upload.run_id,
                upload.checkpoint_id as i64,
                upload.generation as i64,
                upload.participant_id,
                digest,
                now_ms as i64
            ],
        )
        .map_err(|_| storage_error("cannot store snapshot upload"))?;
        tx.commit()
            .map_err(|_| storage_error("cannot commit snapshot upload"))?;
        Ok(true)
    }

    /// Prepare report for a source participant: persist its replay position.
    pub fn prepare_source(
        &mut self,
        run_id: &str,
        generation: u64,
        checkpoint_id: u64,
        participant_id: &str,
        position: Value,
        now_ms: u64,
    ) -> Result<Value, EngineError> {
        if let Some(shared) = &self.shared {
            return shared.prepare_source(
                run_id,
                generation,
                checkpoint_id,
                participant_id,
                position,
                now_ms,
            );
        }
        if position.is_null() {
            return Err(error("invalid_position", "position must not be null"));
        }
        bounded_json(
            &position,
            MAX_POSITION_BYTES,
            "invalid_position",
            "source position",
        )?;
        let (_, already) = self.prepare_report(
            PreparedKind::Source(position),
            run_id,
            generation,
            checkpoint_id,
            participant_id,
            now_ms,
        )?;
        let mut detail = self.checkpoint_detail(run_id, checkpoint_id)?;
        detail["alreadyPrepared"] = json!(already);
        Ok(detail)
    }

    /// Prepare report for an operator participant. The referenced snapshot
    /// must already have been uploaded by the same participant for this
    /// checkpoint.
    pub fn prepare_operator(
        &mut self,
        run_id: &str,
        generation: u64,
        checkpoint_id: u64,
        participant_id: &str,
        snapshot_digest: &str,
        now_ms: u64,
    ) -> Result<Value, EngineError> {
        if let Some(shared) = &self.shared {
            return shared.prepare_operator(
                run_id,
                generation,
                checkpoint_id,
                participant_id,
                snapshot_digest,
                now_ms,
            );
        }
        if !is_digest(snapshot_digest) {
            return Err(error(
                "invalid_snapshot_digest",
                "snapshotDigest must be 64 lowercase hex characters",
            ));
        }
        let (_, already) = self.prepare_report(
            PreparedKind::Operator(snapshot_digest.to_owned()),
            run_id,
            generation,
            checkpoint_id,
            participant_id,
            now_ms,
        )?;
        let mut detail = self.checkpoint_detail(run_id, checkpoint_id)?;
        detail["alreadyPrepared"] = json!(already);
        Ok(detail)
    }

    /// Prepare report for a sink participant: register a durable output handle
    /// descriptor bound to this run, generation, checkpoint and participant.
    pub fn prepare_sink(
        &mut self,
        run_id: &str,
        generation: u64,
        checkpoint_id: u64,
        participant_id: &str,
        output_handle: Value,
        now_ms: u64,
    ) -> Result<Value, EngineError> {
        if let Some(shared) = &self.shared {
            return shared.prepare_sink(
                run_id,
                generation,
                checkpoint_id,
                participant_id,
                output_handle,
                now_ms,
            );
        }
        if !output_handle.is_object() {
            return Err(error(
                "invalid_output_handle",
                "outputHandle must be a JSON object describing the sink transaction handle",
            ));
        }
        bounded_json(
            &output_handle,
            MAX_OUTPUT_HANDLE_BYTES,
            "invalid_output_handle",
            "outputHandle",
        )?;
        let (_, already) = self.prepare_report(
            PreparedKind::Sink(output_handle),
            run_id,
            generation,
            checkpoint_id,
            participant_id,
            now_ms,
        )?;
        let mut detail = self.checkpoint_detail(run_id, checkpoint_id)?;
        detail["alreadyPrepared"] = json!(already);
        Ok(detail)
    }

    fn prepare_report(
        &mut self,
        kind: PreparedKind,
        run_id: &str,
        generation: u64,
        checkpoint_id: u64,
        participant_id: &str,
        now_ms: u64,
    ) -> Result<(u64, bool), EngineError> {
        let (expected_kind, kind_text, payload) = match &kind {
            PreparedKind::Source(position) => (
                ParticipantKind::Source,
                "source",
                json!({"position": position}),
            ),
            PreparedKind::Operator(digest) => (
                ParticipantKind::Operator,
                "operator",
                json!({"snapshotDigest": digest}),
            ),
            PreparedKind::Sink(handle) => (
                ParticipantKind::Sink,
                "sink",
                json!({"outputHandle": handle}),
            ),
        };
        self.validate_preparing_checkpoint(
            run_id,
            generation,
            checkpoint_id,
            participant_id,
            expected_kind,
        )?;
        let payload_text = serde_json::to_string(&payload)
            .map_err(|_| storage_error("cannot encode prepare report"))?;
        let tx = self.transaction()?;
        let run = load_run(&tx, run_id)?.ok_or_else(|| {
            error(
                "run_not_found",
                format!("checkpoint run '{run_id}' does not exist"),
            )
        })?;
        ensure_generation(&run, generation)?;
        let declared = participant(&run, participant_id)?;
        ensure_kind(declared, expected_kind)?;
        let checkpoint = load_checkpoint(&tx, run_id, checkpoint_id)?.ok_or_else(|| {
            error(
                "checkpoint_not_found",
                format!("checkpoint '{run_id}@{checkpoint_id}' does not exist"),
            )
        })?;
        if checkpoint.generation != generation {
            return Err(error(
                "stale_generation",
                "checkpoint belongs to an older generation",
            ));
        }
        if checkpoint.state != "preparing" {
            return Err(error(
                "checkpoint_closed",
                format!("checkpoint {checkpoint_id} is already {}", checkpoint.state),
            ));
        }
        let existing: Option<(String, String, i64)> = tx
            .query_row(
                "SELECT kind, payload, generation FROM reports
                 WHERE run_id=?1 AND checkpoint_id=?2 AND participant_id=?3",
                params![run_id, checkpoint_id as i64, participant_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .map_err(|_| storage_error("cannot read checkpoint reports"))?;
        if let Some((existing_kind, existing_payload, existing_generation)) = existing {
            if existing_kind == kind_text
                && existing_payload == payload_text
                && existing_generation.max(0) as u64 == generation
            {
                tx.commit()
                    .map_err(|_| storage_error("cannot commit prepare report"))?;
                return Ok((checkpoint_id, true));
            }
            return Err(error(
                "prepare_conflict",
                format!(
                    "participant '{participant_id}' already prepared different data for checkpoint {checkpoint_id}"
                ),
            ));
        }
        match &kind {
            PreparedKind::Source(_) => {}
            PreparedKind::Operator(digest) => {
                let upload: Option<(String, i64)> = tx
                    .query_row(
                        "SELECT digest, generation FROM snapshot_uploads
                         WHERE run_id=?1 AND checkpoint_id=?2 AND participant_id=?3",
                        params![run_id, checkpoint_id as i64, participant_id],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .optional()
                    .map_err(|_| storage_error("cannot read snapshots"))?;
                let Some((upload_digest, upload_generation)) = upload else {
                    return Err(error(
                        "snapshot_not_uploaded",
                        format!(
                            "participant '{participant_id}' has not uploaded a snapshot for checkpoint {checkpoint_id}"
                        ),
                    ));
                };
                if upload_generation.max(0) as u64 != generation || upload_digest != *digest {
                    return Err(error(
                        "snapshot_not_uploaded",
                        format!("participant '{participant_id}' has no matching snapshot upload"),
                    ));
                }
                if load_blob(&tx, digest)?.is_none() {
                    return Err(error("snapshot_missing", "snapshot metadata is missing"));
                }
            }
            PreparedKind::Sink(handle) => {
                let handle_id = handle_id_for(run_id, checkpoint_id, participant_id);
                let descriptor = serde_json::to_string(handle)
                    .map_err(|_| storage_error("cannot encode output handle"))?;
                tx.execute(
                    "INSERT INTO output_handles(run_id, handle_id, checkpoint_id, generation,
                        participant_id, descriptor, state, updated_at_ms)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'prepared', ?7)",
                    params![
                        run_id,
                        handle_id,
                        checkpoint_id as i64,
                        generation as i64,
                        participant_id,
                        descriptor,
                        now_ms as i64
                    ],
                )
                .map_err(|_| storage_error("cannot store output handle"))?;
            }
        }
        tx.execute(
            "INSERT INTO reports(run_id, checkpoint_id, participant_id, generation, kind, payload, created_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                run_id,
                checkpoint_id as i64,
                participant_id,
                generation as i64,
                kind_text,
                payload_text,
                now_ms as i64
            ],
        )
        .map_err(|_| storage_error("cannot store prepare report"))?;
        tx.execute(
            "UPDATE checkpoint_runs SET updated_at_ms=?1 WHERE run_id=?2",
            params![now_ms as i64, run_id],
        )
        .map_err(|_| storage_error("cannot update checkpoint run"))?;
        tx.commit()
            .map_err(|_| storage_error("cannot commit prepare report"))?;
        Ok((checkpoint_id, false))
    }

    // ------------------------------------------------------------------
    // Commit decision
    // ------------------------------------------------------------------

    fn build_manifest(
        &self,
        run: &RunRow,
        checkpoint: &CheckpointRow,
    ) -> Result<(Manifest, String, Vec<HandleRow>), EngineError> {
        let reports = self.read_reports(&run.run_id, checkpoint.checkpoint_id)?;
        let by_participant: std::collections::BTreeMap<&str, &ReportRow> = reports
            .iter()
            .map(|report| (report.participant_id.as_str(), report))
            .collect();
        let missing: Vec<&str> = run
            .participants
            .iter()
            .filter(|participant| !by_participant.contains_key(participant.id.as_str()))
            .map(|participant| participant.id.as_str())
            .collect();
        if !missing.is_empty() {
            return Err(error(
                "checkpoint_incomplete",
                format!(
                    "checkpoint {} is missing prepare reports from: {}",
                    checkpoint.checkpoint_id,
                    missing.join(", ")
                ),
            ));
        }
        let handles = read_handles(&self.db, &run.run_id)?;
        let mut positions = Vec::new();
        let mut snapshots = Vec::new();
        let mut manifest_handles = Vec::new();
        for participant in &run.participants {
            let report = by_participant[participant.id.as_str()];
            if report.generation != checkpoint.generation {
                return Err(error(
                    "stale_generation",
                    format!(
                        "report for participant '{}' belongs to another generation",
                        participant.id
                    ),
                ));
            }
            match participant.kind {
                ParticipantKind::Source => {
                    if report.kind != "source" {
                        return Err(storage_error(
                            "stored report kind does not match participant",
                        ));
                    }
                    let payload: Value = serde_json::from_str(&report.payload)
                        .map_err(|_| storage_error("stored prepare report is invalid"))?;
                    let position = payload
                        .get("position")
                        .cloned()
                        .ok_or_else(|| storage_error("stored source report has no position"))?;
                    if position.is_null() {
                        return Err(error(
                            "invalid_position",
                            "source position must not be null",
                        ));
                    }
                    bounded_json(
                        &position,
                        MAX_POSITION_BYTES,
                        "invalid_position",
                        "source position",
                    )?;
                    positions.push(ManifestPosition {
                        participant_id: participant.id.clone(),
                        position,
                    });
                }
                ParticipantKind::Operator => {
                    if report.kind != "operator" {
                        return Err(storage_error(
                            "stored report kind does not match participant",
                        ));
                    }
                    let payload: Value = serde_json::from_str(&report.payload)
                        .map_err(|_| storage_error("stored prepare report is invalid"))?;
                    let digest = payload
                        .get("snapshotDigest")
                        .and_then(Value::as_str)
                        .ok_or_else(|| {
                            storage_error("stored operator report has no snapshot digest")
                        })?
                        .to_owned();
                    let upload = self
                        .db
                        .query_row(
                            "SELECT digest, generation FROM snapshot_uploads
                             WHERE run_id=?1 AND checkpoint_id=?2 AND participant_id=?3",
                            params![run.run_id, checkpoint.checkpoint_id as i64, participant.id],
                            |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
                        )
                        .optional()
                        .map_err(|_| storage_error("cannot read snapshots"))?
                        .ok_or_else(|| {
                            error("snapshot_missing", "operator snapshot upload is missing")
                        })?;
                    if upload.0 != digest || upload.1.max(0) as u64 != checkpoint.generation {
                        return Err(error(
                            "snapshot_missing",
                            format!(
                                "operator snapshot for '{}' does not match its prepare report",
                                participant.id
                            ),
                        ));
                    }
                    let blob = load_blob(&self.db, &digest)?.ok_or_else(|| {
                        error(
                            "snapshot_missing",
                            format!("snapshot {digest} metadata is missing"),
                        )
                    })?;
                    // The manifest must reference only bytes that are durably
                    // readable and match their content digest.
                    self.verify_blob(&digest, blob.size_bytes)?;
                    snapshots.push(ManifestSnapshot {
                        participant_id: participant.id.clone(),
                        digest,
                        size_bytes: blob.size_bytes,
                    });
                }
                ParticipantKind::Sink => {
                    if report.kind != "sink" {
                        return Err(storage_error(
                            "stored report kind does not match participant",
                        ));
                    }
                    let payload: Value = serde_json::from_str(&report.payload)
                        .map_err(|_| storage_error("stored prepare report is invalid"))?;
                    let descriptor = payload
                        .get("outputHandle")
                        .cloned()
                        .ok_or_else(|| storage_error("stored sink report has no output handle"))?;
                    let handle_id =
                        handle_id_for(&run.run_id, checkpoint.checkpoint_id, &participant.id);
                    let handle = handles
                        .iter()
                        .find(|handle| handle.handle_id == handle_id)
                        .ok_or_else(|| storage_error("stored output handle is missing"))?;
                    if handle.checkpoint_id != checkpoint.checkpoint_id
                        || handle.participant_id != participant.id
                        || handle.state != "prepared"
                    {
                        return Err(storage_error("stored output handle is inconsistent"));
                    }
                    manifest_handles.push(ManifestHandle {
                        handle_id,
                        participant_id: participant.id.clone(),
                        descriptor,
                    });
                }
            }
        }
        let manifest = Manifest {
            format: CHECKPOINT_FORMAT.to_owned(),
            run_id: run.run_id.clone(),
            task_id: run.task_id.clone(),
            plan_id: run.plan_id.clone(),
            plan_digest: run.plan_digest.clone(),
            state_identity: run.state_identity.clone(),
            state_encoding: run.state_encoding.clone(),
            checkpoint_id: checkpoint.checkpoint_id,
            generation: checkpoint.generation,
            positions,
            snapshots,
            output_handles: manifest_handles,
        };
        let bytes = serde_json::to_vec(&manifest)
            .map_err(|_| storage_error("cannot encode checkpoint manifest"))?;
        if bytes.len() > MAX_MANIFEST_BYTES {
            return Err(error(
                "manifest_too_large",
                format!("checkpoint manifest is limited to {MAX_MANIFEST_BYTES} bytes"),
            ));
        }
        let digest = sha256_hex(&bytes);
        Ok((manifest, digest, handles))
    }

    fn read_reports(
        &self,
        run_id: &str,
        checkpoint_id: u64,
    ) -> Result<Vec<ReportRow>, EngineError> {
        let mut statement = self
            .db
            .prepare(
                "SELECT participant_id, generation, kind, payload, created_at_ms
                 FROM reports WHERE run_id=?1 AND checkpoint_id=?2
                 ORDER BY participant_id ASC",
            )
            .map_err(|_| storage_error("cannot read checkpoint reports"))?;
        let rows = statement
            .query_map(params![run_id, checkpoint_id as i64], |row| {
                Ok(ReportRow {
                    participant_id: row.get(0)?,
                    generation: row.get::<_, i64>(1)?.max(0) as u64,
                    kind: row.get(2)?,
                    payload: row.get(3)?,
                    created_at_ms: row.get::<_, i64>(4)?.max(0) as u64,
                })
            })
            .map_err(|_| storage_error("cannot read checkpoint reports"))?;
        let mut reports = Vec::new();
        for row in rows {
            reports.push(row.map_err(|_| storage_error("cannot read checkpoint reports"))?);
        }
        Ok(reports)
    }

    /// Atomically record the commit decision and manifest once every declared
    /// participant has prepared and every snapshot has been verified. Repeating
    /// the call after success returns the existing decision (`created=false`).
    /// Nothing is recorded if any participant is missing or a snapshot is
    /// missing/corrupt.
    pub fn resolve_checkpoint(
        &mut self,
        run_id: &str,
        generation: u64,
        checkpoint_id: u64,
        now_ms: u64,
    ) -> Result<(Value, bool), EngineError> {
        if let Some(shared) = &self.shared {
            return shared.resolve_checkpoint(run_id, generation, checkpoint_id, now_ms);
        }
        if !valid_id(run_id) {
            return Err(invalid_id("invalid_run_id", "runId"));
        }
        let run = load_run(&self.db, run_id)?.ok_or_else(|| {
            error(
                "run_not_found",
                format!("checkpoint run '{run_id}' does not exist"),
            )
        })?;
        ensure_generation(&run, generation)?;
        let checkpoint = load_checkpoint(&self.db, run_id, checkpoint_id)?.ok_or_else(|| {
            error(
                "checkpoint_not_found",
                format!("checkpoint '{run_id}@{checkpoint_id}' does not exist"),
            )
        })?;
        if checkpoint.state == "aborted" {
            return Err(error(
                "checkpoint_aborted",
                format!("checkpoint {checkpoint_id} was aborted by recovery and cannot commit"),
            ));
        }
        if checkpoint.generation != generation {
            return Err(error(
                "stale_generation",
                "checkpoint belongs to an older generation",
            ));
        }
        match checkpoint.state.as_str() {
            "committed" => {
                let mut detail = self.checkpoint_detail(run_id, checkpoint_id)?;
                detail["created"] = json!(false);
                return Ok((detail, false));
            }
            "preparing" => {}
            _ => return Err(storage_error("stored checkpoint state is invalid")),
        }
        let (manifest, manifest_digest, _) = self.build_manifest(&run, &checkpoint)?;
        let manifest_text = serde_json::to_string(&manifest)
            .map_err(|_| storage_error("cannot encode checkpoint manifest"))?;
        let created = {
            let tx = self.transaction()?;
            let current = load_run(&tx, run_id)?
                .ok_or_else(|| error("run_not_found", "checkpoint run disappeared"))?;
            ensure_generation(&current, generation)?;
            let latest = load_checkpoint(&tx, run_id, checkpoint_id)?
                .ok_or_else(|| error("checkpoint_not_found", "checkpoint disappeared"))?;
            match latest.state.as_str() {
                "committed" => {
                    tx.commit()
                        .map_err(|_| storage_error("cannot commit checkpoint decision"))?;
                    false
                }
                "aborted" => {
                    return Err(error(
                        "checkpoint_aborted",
                        format!(
                            "checkpoint {checkpoint_id} was aborted by recovery and cannot commit"
                        ),
                    ));
                }
                "preparing" => {
                    tx.execute(
                        "UPDATE checkpoints SET state='committed', decision='commit',
                            manifest_digest=?1, manifest=?2, decided_at_ms=?3
                         WHERE run_id=?4 AND checkpoint_id=?5 AND state='preparing'",
                        params![
                            manifest_digest,
                            manifest_text,
                            now_ms as i64,
                            run_id,
                            checkpoint_id as i64
                        ],
                    )
                    .map_err(|_| storage_error("cannot store commit decision"))?;
                    tx.execute(
                        "UPDATE output_handles SET state='commit_pending', updated_at_ms=?1
                         WHERE run_id=?2 AND checkpoint_id=?3 AND state='prepared'",
                        params![now_ms as i64, run_id, checkpoint_id as i64],
                    )
                    .map_err(|_| storage_error("cannot mark output handles pending"))?;
                    let last = current
                        .last_committed_checkpoint
                        .unwrap_or(0)
                        .max(checkpoint_id);
                    tx.execute(
                        "UPDATE checkpoint_runs SET last_committed_checkpoint=?1, updated_at_ms=?2
                         WHERE run_id=?3",
                        params![last as i64, now_ms as i64, run_id],
                    )
                    .map_err(|_| storage_error("cannot update checkpoint run"))?;
                    tx.commit()
                        .map_err(|_| storage_error("cannot commit checkpoint decision"))?;
                    true
                }
                _ => return Err(storage_error("stored checkpoint state is invalid")),
            }
        };
        let mut detail = self.checkpoint_detail(run_id, checkpoint_id)?;
        detail["created"] = json!(created);
        Ok((detail, created))
    }

    // ------------------------------------------------------------------
    // Output acknowledgement
    // ------------------------------------------------------------------

    /// Idempotently acknowledge that a sink's output handle is committed.
    /// Only handles whose checkpoint has a durable commit decision can be
    /// acknowledged, and only the current generation may acknowledge them.
    pub fn ack_output(
        &mut self,
        run_id: &str,
        generation: u64,
        handle_id: &str,
        outcome: &str,
        now_ms: u64,
    ) -> Result<Value, EngineError> {
        if let Some(shared) = &self.shared {
            return shared.ack_output(run_id, generation, handle_id, outcome, now_ms);
        }
        if !valid_id(run_id) {
            return Err(invalid_id("invalid_run_id", "runId"));
        }
        if handle_id.is_empty() || handle_id.len() > 192 || handle_id.chars().any(char::is_control)
        {
            return Err(error(
                "invalid_handle_id",
                "handleId must be 1-192 non-control characters",
            ));
        }
        if outcome != "committed" {
            return Err(error(
                "invalid_outcome",
                "acknowledgement outcome must be 'committed'; uncommitted writes are aborted by recovery",
            ));
        }
        let tx = self.transaction()?;
        let run = load_run(&tx, run_id)?.ok_or_else(|| {
            error(
                "run_not_found",
                format!("checkpoint run '{run_id}' does not exist"),
            )
        })?;
        ensure_generation(&run, generation)?;
        let handle = read_handles(&tx, run_id)?
            .into_iter()
            .find(|handle| handle.handle_id == handle_id)
            .ok_or_else(|| {
                error(
                    "handle_not_found",
                    format!("output handle '{handle_id}' does not exist"),
                )
            })?;
        let checkpoint = load_checkpoint(&tx, run_id, handle.checkpoint_id)?
            .ok_or_else(|| storage_error("output handle references a missing checkpoint"))?;
        if checkpoint.state != "committed" || checkpoint.decision.as_deref() != Some("commit") {
            return Err(error(
                "handle_not_committable",
                format!(
                    "output handle '{handle_id}' belongs to checkpoint {} which has no durable commit decision",
                    handle.checkpoint_id
                ),
            ));
        }
        let already = handle.state == "committed";
        let state = match handle.state.as_str() {
            "commit_pending" => {
                tx.execute(
                    "UPDATE output_handles SET state='committed', updated_at_ms=?1
                     WHERE run_id=?2 AND handle_id=?3 AND state='commit_pending'",
                    params![now_ms as i64, run_id, handle_id],
                )
                .map_err(|_| storage_error("cannot acknowledge output handle"))?;
                "committed"
            }
            "committed" => "committed",
            "aborted" => {
                return Err(error(
                    "handle_not_committable",
                    format!(
                        "output handle '{handle_id}' was aborted by recovery and cannot commit"
                    ),
                ));
            }
            _ => {
                return Err(error(
                    "handle_not_committable",
                    format!("output handle '{handle_id}' is not ready to commit"),
                ));
            }
        };
        tx.commit()
            .map_err(|_| storage_error("cannot commit output acknowledgement"))?;
        let updated_at_ms = if already {
            handle.updated_at_ms
        } else {
            now_ms
        };
        let mut value = handle_value(&handle, state, updated_at_ms);
        value["alreadyAcknowledged"] = json!(already);
        value["acknowledgedByGeneration"] = json!(generation);
        Ok(value)
    }

    // ------------------------------------------------------------------
    // Recovery and fencing
    // ------------------------------------------------------------------

    fn checkpoint_manifest(
        &self,
        run_id: &str,
        checkpoint_id: u64,
    ) -> Result<(Manifest, String), EngineError> {
        let checkpoint = load_checkpoint(&self.db, run_id, checkpoint_id)?
            .ok_or_else(|| storage_error("committed checkpoint is missing"))?;
        let manifest_text = checkpoint
            .manifest
            .ok_or_else(|| storage_error("committed checkpoint has no manifest"))?;
        let manifest_digest = checkpoint
            .manifest_digest
            .ok_or_else(|| storage_error("committed checkpoint has no manifest digest"))?;
        let manifest: Manifest = serde_json::from_str(&manifest_text)
            .map_err(|_| storage_error("stored checkpoint manifest is invalid"))?;
        if manifest.format != CHECKPOINT_FORMAT
            || manifest.run_id != run_id
            || manifest.checkpoint_id != checkpoint_id
        {
            return Err(storage_error(
                "stored checkpoint manifest does not match its checkpoint",
            ));
        }
        let bytes = serde_json::to_vec(&manifest)
            .map_err(|_| storage_error("cannot encode checkpoint manifest"))?;
        if sha256_hex(&bytes) != manifest_digest {
            return Err(storage_error("stored checkpoint manifest digest mismatch"));
        }
        Ok((manifest, manifest_digest))
    }

    /// Fence every older generation and recover the run to a consistent state.
    ///
    /// * An uncommitted preparing checkpoint is aborted together with its
    ///   prepared output handles; recovery restores the last committed
    ///   checkpoint (or the empty initial state).
    /// * A committed decision is never rolled back: any output handles still
    ///   awaiting acknowledgement are returned as `pendingOutputs` with
    ///   `action="commit_pending"` and restore points to that committed
    ///   checkpoint.
    ///
    /// The increment of `currentGeneration` and the abort are committed in one
    /// SQLite transaction. Old generations are rejected by every write path as
    /// soon as this returns.
    pub fn recover(&mut self, run_id: &str, now_ms: u64) -> Result<Value, EngineError> {
        if let Some(shared) = &self.shared {
            return shared.recover(run_id, now_ms, None);
        }
        if !valid_id(run_id) {
            return Err(invalid_id("invalid_run_id", "runId"));
        }
        let mut aborted_checkpoint = None;
        let mut aborted_handles = Vec::new();
        let mut pending_outputs = Vec::new();
        let mut restore_target: Option<u64>;
        let (previous_generation, new_generation) = {
            let tx = self.transaction()?;
            let run = load_run(&tx, run_id)?.ok_or_else(|| {
                error(
                    "run_not_found",
                    format!("checkpoint run '{run_id}' does not exist"),
                )
            })?;
            let previous = run.current_generation;
            let new = previous
                .checked_add(1)
                .ok_or_else(|| error("generation_exhausted", "execution generation overflow"))?;
            let preparing: Vec<u64> = {
                let mut statement = tx
                    .prepare(
                        "SELECT checkpoint_id FROM checkpoints
                         WHERE run_id=?1 AND state='preparing' ORDER BY checkpoint_id ASC",
                    )
                    .map_err(|_| storage_error("cannot read checkpoints"))?;
                let rows = statement
                    .query_map([run_id], |row| row.get::<_, i64>(0))
                    .map_err(|_| storage_error("cannot read checkpoints"))?;
                let mut ids = Vec::new();
                for row in rows {
                    ids.push(
                        row.map_err(|_| storage_error("cannot read checkpoints"))?
                            .max(0) as u64,
                    );
                }
                ids
            };
            if !preparing.is_empty() {
                let handles = read_handles(&tx, run_id)?;
                for checkpoint_id in &preparing {
                    for handle in handles.iter().filter(|handle| {
                        handle.checkpoint_id == *checkpoint_id && handle.state == "prepared"
                    }) {
                        tx.execute(
                            "UPDATE output_handles SET state='aborted', updated_at_ms=?1
                             WHERE run_id=?2 AND handle_id=?3 AND state='prepared'",
                            params![now_ms as i64, run_id, handle.handle_id],
                        )
                        .map_err(|_| storage_error("cannot abort output handle"))?;
                        aborted_handles.push(handle_value(handle, "aborted", now_ms));
                    }
                    tx.execute(
                        "UPDATE checkpoints SET state='aborted', decision='abort', decided_at_ms=?1
                         WHERE run_id=?2 AND checkpoint_id=?3 AND state='preparing'",
                        params![now_ms as i64, run_id, *checkpoint_id as i64],
                    )
                    .map_err(|_| storage_error("cannot abort checkpoint"))?;
                    aborted_checkpoint = Some(*checkpoint_id);
                }
            }
            tx.execute(
                "UPDATE checkpoint_runs SET current_generation=?1, updated_at_ms=?2 WHERE run_id=?3",
                params![new as i64, now_ms as i64, run_id],
            )
            .map_err(|_| storage_error("cannot advance generation"))?;
            for handle in read_handles(&tx, run_id)?
                .into_iter()
                .filter(|handle| handle.state == "commit_pending")
            {
                pending_outputs.push(handle_row_value(&handle));
            }
            restore_target = run.last_committed_checkpoint;
            tx.commit()
                .map_err(|_| storage_error("cannot commit recovery"))?;
            (previous, new)
        };
        let orphan_temp_files_removed = prune_temp_files(&self.snapshots_dir);
        let handles = read_handles(&self.db, run_id)?;
        let restore = match restore_target.take() {
            Some(checkpoint_id) => {
                let (manifest, manifest_digest) =
                    self.checkpoint_manifest(run_id, checkpoint_id)?;
                for snapshot in &manifest.snapshots {
                    let blob = load_blob(&self.db, &snapshot.digest)?.ok_or_else(|| {
                        error("snapshot_missing", "committed snapshot metadata is missing")
                    })?;
                    if blob.size_bytes != snapshot.size_bytes {
                        return Err(error(
                            "snapshot_corrupt",
                            "committed snapshot size does not match its manifest",
                        ));
                    }
                    self.verify_blob(&snapshot.digest, snapshot.size_bytes)?;
                }
                let restored_handles: Vec<Value> = handles
                    .iter()
                    .filter(|handle| handle.checkpoint_id == checkpoint_id)
                    .map(handle_row_value)
                    .collect();
                json!({
                    "checkpointId": checkpoint_id,
                    "manifestDigest": manifest_digest,
                    "positions": manifest.positions,
                    "snapshots": manifest.snapshots,
                    "outputHandles": restored_handles,
                    "manifest": manifest,
                })
            }
            None => json!({
                "checkpointId": 0,
                "manifestDigest": null,
                "positions": [],
                "snapshots": [],
                "outputHandles": [],
                "manifest": null,
            }),
        };
        let action = if !pending_outputs.is_empty() {
            "commit_pending"
        } else if aborted_checkpoint.is_some() {
            "rollback"
        } else {
            "clean"
        };
        Ok(json!({
            "runId": run_id,
            "previousGeneration": previous_generation,
            "generation": new_generation,
            "action": action,
            "abortedCheckpointId": aborted_checkpoint,
            "restore": restore,
            "pendingOutputs": pending_outputs,
            "abortedHandles": aborted_handles,
            "orphanTempFilesRemoved": orphan_temp_files_removed,
        }))
    }

    /// Move a quiescent run from a published plan to a compatible plan version
    /// in the same shared-storage transaction as recovery. The migration is
    /// only allowed at the pinned generation of a fully acknowledged generic
    /// checkpoint; any mismatch leaves the run's plan pointer and generation
    /// unchanged.
    pub(crate) fn migrate(
        &mut self,
        run_id: &str,
        migration: &Migration,
        from: &super::CompiledPlan,
        to: &super::CompiledPlan,
        now_ms: u64,
    ) -> Result<Value, EngineError> {
        migration.check(from, to)?;
        let Some(shared) = &self.shared else {
            return Err(error(
                "migration_requires_shared",
                "savepoint migration requires the shared checkpoint store",
            ));
        };
        shared.recover(
            run_id,
            now_ms,
            Some((migration, &from.digest, &from.state_identity)),
        )
    }

    // ------------------------------------------------------------------
    // Read resources
    // ------------------------------------------------------------------

    fn checkpoint_summary_value(
        &self,
        run: &RunRow,
        checkpoint: &CheckpointRow,
    ) -> Result<Value, EngineError> {
        let reports = self.read_reports(&checkpoint.run_id, checkpoint.checkpoint_id)?;
        let prepared: Vec<&str> = reports
            .iter()
            .map(|report| report.participant_id.as_str())
            .collect();
        let prepared_count = run
            .participants
            .iter()
            .filter(|participant| prepared.contains(&participant.id.as_str()))
            .count();
        let pending: Vec<&str> = run
            .participants
            .iter()
            .filter(|participant| !prepared.contains(&participant.id.as_str()))
            .map(|participant| participant.id.as_str())
            .collect();
        let state = if checkpoint.state == "preparing" && prepared_count == run.participants.len() {
            "prepared"
        } else {
            checkpoint.state.as_str()
        };
        Ok(json!({
            "runId": checkpoint.run_id,
            "checkpointId": checkpoint.checkpoint_id,
            "generation": checkpoint.generation,
            "state": state,
            "preparedParticipants": prepared_count,
            "totalParticipants": run.participants.len(),
            "pendingParticipants": pending,
            "decision": checkpoint.decision,
            "manifestDigest": checkpoint.manifest_digest,
            "createdAtMs": checkpoint.created_at_ms,
            "decidedAtMs": checkpoint.decided_at_ms,
        }))
    }

    pub fn checkpoint_detail(
        &self,
        run_id: &str,
        checkpoint_id: u64,
    ) -> Result<Value, EngineError> {
        if let Some(shared) = &self.shared {
            return shared.checkpoint_detail(run_id, checkpoint_id);
        }
        let run = load_run(&self.db, run_id)?.ok_or_else(|| {
            error(
                "run_not_found",
                format!("checkpoint run '{run_id}' does not exist"),
            )
        })?;
        let checkpoint = load_checkpoint(&self.db, run_id, checkpoint_id)?.ok_or_else(|| {
            error(
                "checkpoint_not_found",
                format!("checkpoint '{run_id}@{checkpoint_id}' does not exist"),
            )
        })?;
        let mut value = self.checkpoint_summary_value(&run, &checkpoint)?;
        let reports = self.read_reports(run_id, checkpoint_id)?;
        let mut participants = Vec::new();
        let mut report_values = Vec::new();
        for participant in &run.participants {
            let report = reports
                .iter()
                .find(|report| report.participant_id == participant.id);
            participants.push(json!({
                "id": participant.id,
                "kind": participant.kind.as_str(),
                "status": if report.is_some() { "prepared" } else { "pending" },
            }));
            if let Some(report) = report {
                let payload: Value = serde_json::from_str(&report.payload)
                    .map_err(|_| storage_error("stored prepare report is invalid"))?;
                let mut item = json!({
                    "participantId": report.participant_id,
                    "kind": report.kind,
                    "preparedAtMs": report.created_at_ms,
                });
                match participant.kind {
                    ParticipantKind::Source => {
                        item["position"] = payload.get("position").cloned().unwrap_or(Value::Null);
                    }
                    ParticipantKind::Operator => {
                        item["snapshotDigest"] = payload
                            .get("snapshotDigest")
                            .cloned()
                            .unwrap_or(Value::Null);
                    }
                    ParticipantKind::Sink => {
                        item["handleId"] =
                            json!(handle_id_for(run_id, checkpoint_id, &participant.id));
                        item["outputHandle"] =
                            payload.get("outputHandle").cloned().unwrap_or(Value::Null);
                    }
                }
                report_values.push(item);
            }
        }
        value["participants"] = json!(participants);
        value["reports"] = json!(report_values);
        value["manifest"] = match &checkpoint.manifest {
            Some(text) => serde_json::from_str(text)
                .map_err(|_| storage_error("stored checkpoint manifest is invalid"))?,
            None => Value::Null,
        };
        value["outputHandles"] = json!(
            read_handles(&self.db, run_id)?
                .iter()
                .filter(|handle| handle.checkpoint_id == checkpoint_id)
                .map(handle_row_value)
                .collect::<Vec<_>>()
        );
        Ok(value)
    }

    pub fn list_checkpoints(
        &self,
        run_filter: Option<&str>,
        state_filter: Option<&str>,
        limit: usize,
        offset: usize,
    ) -> Result<(Vec<Value>, bool), EngineError> {
        if let Some(shared) = &self.shared {
            return shared.list_checkpoints(run_filter, state_filter, limit, offset);
        }
        if let Some(state) = state_filter
            && !matches!(state, "preparing" | "prepared" | "committed" | "aborted")
        {
            return Err(error(
                "invalid_state_filter",
                "state filter must be preparing, prepared, committed or aborted",
            ));
        }
        let mut statement = self
            .db
            .prepare(
                "SELECT run_id, checkpoint_id, generation, state, decision, manifest_digest,
                        manifest, created_at_ms, decided_at_ms
                 FROM checkpoints ORDER BY run_id ASC, checkpoint_id DESC",
            )
            .map_err(|_| storage_error("cannot read checkpoints"))?;
        let rows = statement
            .query_map([], read_checkpoint)
            .map_err(|_| storage_error("cannot read checkpoints"))?;
        let mut runs = std::collections::BTreeMap::new();
        let mut matched = Vec::new();
        let mut skipped = 0_usize;
        for row in rows {
            let checkpoint = row.map_err(|_| storage_error("cannot read checkpoints"))?;
            if let Some(run_id) = run_filter
                && checkpoint.run_id != run_id
            {
                continue;
            }
            if !runs.contains_key(&checkpoint.run_id) {
                let run = load_run(&self.db, &checkpoint.run_id)?
                    .ok_or_else(|| storage_error("checkpoint references a missing run"))?;
                runs.insert(checkpoint.run_id.clone(), run);
            }
            let run = &runs[&checkpoint.run_id];
            let summary = self.checkpoint_summary_value(run, &checkpoint)?;
            if let Some(state) = state_filter
                && summary["state"] != state
            {
                continue;
            }
            if skipped < offset {
                skipped += 1;
                continue;
            }
            matched.push(summary);
            if matched.len() > limit {
                break;
            }
        }
        let has_more = matched.len() > limit;
        matched.truncate(limit);
        Ok((matched, has_more))
    }

    fn blob_meta_value(&self, blob: &BlobRow, created: bool) -> Result<Value, EngineError> {
        let reference_count: i64 = self
            .db
            .query_row(
                "SELECT count(*) FROM snapshot_uploads WHERE digest=?1",
                [&blob.digest],
                |row| row.get(0),
            )
            .map_err(|_| storage_error("cannot read snapshots"))?;
        Ok(json!({
            "snapshotId": blob.digest,
            "digest": blob.digest,
            "sizeBytes": blob.size_bytes,
            "stateEncoding": blob.state_encoding,
            "createdAtMs": blob.created_at_ms,
            "referenceCount": reference_count.max(0),
            "created": created,
        }))
    }

    pub fn list_snapshots(
        &self,
        limit: usize,
        offset: usize,
    ) -> Result<(Vec<Value>, bool), EngineError> {
        if let Some(shared) = &self.shared {
            return shared.list_snapshots(limit, offset);
        }
        let mut statement = self
            .db
            .prepare(
                "SELECT digest, size_bytes, state_encoding, created_at_ms
                 FROM snapshot_blobs ORDER BY created_at_ms DESC, digest ASC LIMIT ?1 OFFSET ?2",
            )
            .map_err(|_| storage_error("cannot read snapshots"))?;
        let rows = statement
            .query_map(params![(limit + 1) as i64, offset as i64], |row| {
                Ok(BlobRow {
                    references: None,
                    digest: row.get(0)?,
                    size_bytes: row.get::<_, i64>(1)?.max(0) as u64,
                    state_encoding: row.get(2)?,
                    created_at_ms: row.get::<_, i64>(3)?.max(0) as u64,
                })
            })
            .map_err(|_| storage_error("cannot read snapshots"))?;
        let mut blobs = Vec::new();
        for row in rows {
            blobs.push(row.map_err(|_| storage_error("cannot read snapshots"))?);
        }
        let has_more = blobs.len() > limit;
        blobs.truncate(limit);
        let mut items = Vec::with_capacity(blobs.len());
        for blob in &blobs {
            items.push(self.blob_meta_value(blob, false)?);
        }
        Ok((items, has_more))
    }

    pub fn snapshot_detail(&self, digest: &str) -> Result<Value, EngineError> {
        if let Some(shared) = &self.shared {
            return shared.snapshot_detail(digest);
        }
        if !is_digest(digest) {
            return Err(error(
                "invalid_snapshot_id",
                "snapshot id must be a 64-character hex digest",
            ));
        }
        let blob = load_blob(&self.db, digest)?.ok_or_else(|| {
            error(
                "snapshot_not_found",
                format!("snapshot '{digest}' does not exist"),
            )
        })?;
        let bytes = self.verify_blob(&blob.digest, blob.size_bytes)?;
        let state: Value = serde_json::from_slice(&bytes)
            .map_err(|_| error("snapshot_corrupt", "stored snapshot is not valid JSON"))?;
        let mut value = self.blob_meta_value(&blob, false)?;
        value["state"] = state;
        Ok(value)
    }
}

fn prune_temp_files(directory: &Path) -> usize {
    let Ok(entries) = fs::read_dir(directory) else {
        return 0;
    };
    let mut removed = 0;
    for entry in entries.flatten() {
        let name = entry.file_name();
        if name.to_string_lossy().starts_with(".tmp-")
            && entry.file_type().is_ok_and(|kind| kind.is_file())
            && fs::remove_file(entry.path()).is_ok()
        {
            removed += 1;
        }
    }
    removed
}

#[cfg(test)]
mod tests;
