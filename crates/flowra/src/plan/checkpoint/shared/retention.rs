//! Shared operator snapshots. A random allocation token isolates late
//! deletes from new uploads of identical bytes. Reserve capacity and a
//! cleanup receipt before PUT; publication consumes the receipt by CAS.
use super::*;
use flowra_store::DeleteRecord;

const CAPACITY: &str = "checkpoint.capacity";
const TRASH: &str = "checkpoint.retired";

fn failure() -> EngineError {
    storage_error("invalid or unavailable shared snapshot allocation")
}
fn conflict() -> EngineError {
    error(
        "storage_conflict",
        "snapshot allocation changed, retry from the same checkpoint",
    )
}
fn field(value: &Value, key: &str) -> Result<u64, EngineError> {
    value[key].as_u64().ok_or_else(failure)
}
fn put(scope: &str, key: &str, rev: Option<u64>, value: Value, at: u64) -> RecordMutation {
    RecordMutation::Write(RecordWrite {
        scope: scope.into(),
        key: key.into(),
        expected: rev.map_or(ExpectedRevision::Missing, ExpectedRevision::Revision),
        value,
        sort_key: at as i64,
    })
}
fn remove(scope: &str, key: &str, rev: u64) -> RecordMutation {
    RecordMutation::Delete(DeleteRecord {
        scope: scope.into(),
        key: key.into(),
        expected: ExpectedRevision::Revision(rev),
    })
}
fn read(db: &SharedBackend, scope: &str, key: &str) -> Result<Option<Record>, EngineError> {
    db.get_record(scope, key).map_err(|_| failure())
}

#[derive(Default)]
struct Capacity {
    rev: Option<u64>,
    bytes: u64,
    items: u64,
}
impl Capacity {
    fn load(db: &SharedBackend) -> Result<Self, EngineError> {
        let Some(r) = read(db, CAPACITY, "total")? else {
            return Ok(Self::default());
        };
        Ok(Self {
            rev: Some(r.revision),
            bytes: field(&r.value, "bytes")?,
            items: field(&r.value, "items")?,
        })
    }
    fn write(&self) -> RecordMutation {
        put(
            CAPACITY,
            "total",
            self.rev,
            json!({"bytes":self.bytes,"items":self.items}),
            0,
        )
    }
}

impl SharedCheckpoint {
    pub(super) fn snapshot_capacity(&self) -> Result<Value, EngineError> {
        let usage = Capacity::load(&self.backend)?;
        let p = self.backend.lifecycle;
        Ok(
            json!({"items":usage.items,"bytes":usage.bytes,"maxItems":p.max_items,"maxBytes":p.max_bytes,
            "warning":usage.items.saturating_mul(5)>=p.max_items*4 || usage.bytes.saturating_mul(5)>=p.max_bytes*4}),
        )
    }

    pub(super) fn reference_snapshot(
        &self,
        digest: &str,
        bytes: &[u8],
        now: u64,
    ) -> Result<Vec<RecordMutation>, EngineError> {
        let db = &self.backend;
        let size = bytes.len() as u64;
        let mut cap = Capacity::load(db)?;
        if let Some(mut blob) = read(db, BLOB_SCOPE, digest)? {
            if blob.value["digest"] != digest
                || blob.value["state_encoding"] != STATE_ENCODING
                || field(&blob.value, "size_bytes")? != size
            {
                return Err(failure());
            }
            self.verify_object(digest, size)?;
            // Legacy shared digests have no complete reverse index. Pin them.
            if blob.value.get("token").is_none() {
                return Ok(vec![]);
            }
            blob.value["references"] = json!(
                field(&blob.value, "references")?
                    .checked_add(1)
                    .ok_or_else(failure)?
            );
            // Capacity revision prevents a delete/reinsert ABA on blob revision.
            return Ok(vec![
                cap.write(),
                put(
                    BLOB_SCOPE,
                    digest,
                    Some(blob.revision),
                    blob.value,
                    blob.sort_key as u64,
                ),
            ]);
        }
        cap.bytes = cap.bytes.checked_add(size).ok_or_else(failure)?;
        cap.items = cap.items.checked_add(1).ok_or_else(failure)?;
        if cap.bytes > db.lifecycle.max_bytes || cap.items > db.lifecycle.max_items {
            return Err(error(
                "snapshot_quota_exceeded",
                "free retired snapshots or expand storage.lifecycle capacity before retrying",
            ));
        }
        let mut nonce = [0; 32];
        getrandom::fill(&mut nonce).map_err(|_| failure())?;
        let token = sha256_hex(&nonce);
        db.mutate_records(&[
            cap.write(),
            put(
                TRASH,
                &token,
                None,
                json!({"digest":digest,"bytes":size}),
                now,
            ),
        ])
        .map_err(|_| conflict())?;
        db.stage_snapshot(&token, bytes).map_err(|_| failure())?;
        let metadata = json!({"digest":digest,"size_bytes":size,"state_encoding":STATE_ENCODING,
            "created_at_ms":now,"token":token,"references":1});
        Ok(vec![
            remove(TRASH, &token, 1),
            put(BLOB_SCOPE, digest, None, metadata, now),
        ])
    }

    pub(super) fn save_compacted(
        &self,
        state: &mut RunState,
        revision: i64,
        now: u64,
    ) -> Result<(), EngineError> {
        let db = &self.backend;
        if state.sync_managed {
            return Err(error("sync_checkpoint_managed", "use syncs.resume"));
        }
        let latest = state.run.last_committed_checkpoint;
        let floor = state
            .checkpoints
            .keys()
            .rev()
            .nth(db.sync_checkpoint_history as usize)
            .copied();
        let Some(floor) = floor else {
            return self.save_state(&state.run.run_id, Some(revision), state);
        };
        let keep = |id: u64| id > floor || Some(id) == latest;
        let mut released = BTreeMap::<String, u64>::new();
        for (key, upload) in &state.uploads {
            let id = checkpoint_id(key)?;
            if !keep(id) {
                *released.entry(upload.digest.clone()).or_default() += 1;
            }
        }
        if state
            .handles
            .values()
            .any(|h| !keep(h.checkpoint_id) && !matches!(h.state.as_str(), "committed" | "aborted"))
            || state
                .checkpoints
                .iter()
                .any(|(id, r)| !keep(*id) && !matches!(r.state.as_str(), "committed" | "aborted"))
        {
            return Err(failure());
        }
        state.checkpoints.retain(|id, _| keep(*id));
        state.handles.retain(|_, h| keep(h.checkpoint_id));
        state
            .reports
            .retain(|k, _| checkpoint_id(k).is_ok_and(keep));
        state
            .uploads
            .retain(|k, _| checkpoint_id(k).is_ok_and(keep));
        let mut ops = vec![put(
            RUN_SCOPE,
            &state.run.run_id,
            Some(revision as u64),
            serde_json::to_value(&*state).map_err(|_| failure())?,
            0,
        )];
        for (digest, count) in released {
            let mut blob = read(db, BLOB_SCOPE, &digest)?.ok_or_else(failure)?;
            let Some(token) = blob.value.get("token") else {
                continue;
            };
            let token = token
                .as_str()
                .filter(|t| is_digest(t))
                .ok_or_else(failure)?;
            let refs = field(&blob.value, "references")?
                .checked_sub(count)
                .ok_or_else(failure)?;
            if refs == 0 {
                ops.push(remove(BLOB_SCOPE, &digest, blob.revision));
                ops.push(put(
                    TRASH,
                    token,
                    None,
                    json!({"digest":digest,"bytes":field(&blob.value,"size_bytes")?}),
                    now,
                ));
            } else {
                blob.value["references"] = json!(refs);
                ops.push(put(
                    BLOB_SCOPE,
                    &digest,
                    Some(blob.revision),
                    blob.value,
                    blob.sort_key as u64,
                ));
            }
        }
        db.mutate_records(&ops).map_err(|_| conflict())?;
        Ok(())
    }
}

fn checkpoint_id(key: &str) -> Result<u64, EngineError> {
    key.split_once(':')
        .and_then(|(n, _)| n.parse().ok())
        .ok_or_else(failure)
}

pub(crate) fn collect_snapshots(db: &SharedBackend, now: u64) -> Result<(), EngineError> {
    if db.lifecycle.dry_run {
        return Ok(());
    }
    let page = db
        .list_records(TRASH, "", RecordOrder::OrdinalAscending, 16, 0)
        .map_err(|_| failure())?;
    for r in page {
        if now.saturating_sub(r.sort_key as u64) < 1000 * db.lifecycle.grace_seconds {
            continue;
        }
        let digest = r.value["digest"]
            .as_str()
            .filter(|s| is_digest(s))
            .ok_or_else(failure)?;
        let size = field(&r.value, "bytes")?;
        // Win against a concurrent publication before any physical DELETE.
        let rev = if r.value["deleting"] == true {
            r.revision
        } else {
            let mut mark = r.value.clone();
            mark["deleting"] = json!(true);
            db.mutate_records(&[put(
                TRASH,
                &r.key,
                Some(r.revision),
                mark,
                r.sort_key as u64,
            )])
            .map_err(|_| conflict())?;
            r.revision + 1
        };
        db.retire_snapshot(&r.key, digest).map_err(|_| failure())?;
        let mut cap = Capacity::load(db)?;
        cap.bytes = cap.bytes.checked_sub(size).ok_or_else(failure)?;
        cap.items = cap.items.checked_sub(1).ok_or_else(failure)?;
        db.mutate_records(&[cap.write(), remove(TRASH, &r.key, rev)])
            .map_err(|_| conflict())?;
    }
    Ok(())
}
