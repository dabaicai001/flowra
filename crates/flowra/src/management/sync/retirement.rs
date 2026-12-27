//! Drain with pause, then retire the fixed task identity. A tombstone keeps
//! the original target fence and checkpoint lineage reserved for takeover.
use super::*;

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum State {
    Stopped,
    Deleted,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Input {
    sync_id: String,
    scope_digest: String,
}

pub(super) fn digest(parent: &SyncRecord, children: &[SyncRecord]) -> String {
    let keys = std::iter::once(parent)
        .chain(children)
        .map(|r| (&r.id, r.storage_revision.get()))
        .collect::<Vec<_>>();
    sha256_hex(&json!(keys).to_string())
}

pub(crate) fn change(
    runtime: &Runtime,
    store: &Store,
    op: &str,
    input: &Value,
    preview: bool,
) -> Result<Value, ApiError> {
    let p: Input = parse(input)?;
    if !store.shared_sync() {
        return Err(ApiError::conflict("shared_storage_required"));
    }
    let mut parent = load_record(store, &p.sync_id)
        .map_err(|_| store_error())?
        .ok_or_else(|| ApiError::failed("sync_not_found"))?;
    if parent.group_parent.is_some() {
        return Err(ApiError::conflict("group_member_managed"));
    }
    let mut children = if parent.group_tables.is_some() {
        load_group_children(store, &parent).map_err(|_| store_error())?
    } else {
        Vec::new()
    };
    if digest(&parent, &children) != p.scope_digest {
        return Err(ApiError::conflict("sync_revision_conflict"));
    }
    let mut affected = Vec::new();
    let now = unix_ms();
    for r in std::iter::once(&mut parent).chain(&mut children) {
        let run = &r.runtime;
        if run.pending.is_some() || run.checkpoint.as_ref().is_some_and(|c| c.pending_output) {
            return Err(ApiError::conflict("outputs_pending"));
        }
        if !matches!(
            r.status,
            SyncStatus::Paused | SyncStatus::Completed | SyncStatus::Failed
        ) || run.active_job_id.is_some()
            || run.active_step.is_some()
            || (r.group_tables.is_none() && run.checkpoint.is_none())
        {
            return Err(ApiError::conflict("sync_drain_required")
                .message("先暂停并等待所有表排空，再执行操作。"));
        }
        let next = match (op, r.retirement) {
            ("syncs.stop", None) => Some(State::Stopped),
            ("syncs.delete", Some(State::Stopped)) => Some(State::Deleted),
            ("syncs.takeover", Some(_)) => None,
            _ => return Err(ApiError::conflict("invalid_retirement_state")),
        };
        affected.push(json!({"id":r.id,"table":r.table,"generation":run.generation,"head":run.applied.last_handle,"seq":run.applied.seq,"checkpoint":run.checkpoint}));
        r.retirement = next;
        r.updated_at_ms = now;
        r.history_push(now, op, None, None);
    }
    if preview {
        return Ok(
            json!({"syncId":p.sync_id,"scopeDigest":p.scope_digest,"action":op,
            "affected":affected,"preserved":["target","ledger","fence","checkpoints","audit"],"startsWriter":false}),
        );
    }
    store_group(store, &parent, &children)
        .map_err(|_| ApiError::conflict("sync_revision_conflict"))?;
    detail(runtime, store, &p.sync_id)
}
