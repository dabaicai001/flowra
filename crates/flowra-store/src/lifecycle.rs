//! Managed sync storage v1. Every allocation has a durable receipt before
//! PUT. Capacity is returned only after DELETE, by CAS on that same receipt.
use crate::{
    DeleteRecord, ExpectedRevision, ObjectKind, Record, RecordMutation, RecordOrder, RecordWrite,
    RuntimeRecordsStore, S3ObjectStore, StoreError, sha256_hex,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

const ITEMS: &str = "lifecycle.item";
pub const USAGE: &str = "lifecycle.usage";
const SYNC: &str = "management.sync";

#[derive(Debug, Clone, Copy, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Policy {
    pub max_bytes: u64,
    pub max_items: u64,
    pub grace_seconds: u64,
    pub dry_run: bool,
    pub job_history: u64,
    pub generation_history: u64,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            max_bytes: 64 << 30,
            max_items: 65536,
            grace_seconds: 300,
            dry_run: false,
            job_history: 128,
            generation_history: 2,
        }
    }
}

impl Policy {
    pub fn validate(&self) -> Result<(), StoreError> {
        if !(1..=1 << 50).contains(&self.max_bytes)
            || !(1..=10_000_000).contains(&self.max_items)
            || !(1..=2_592_000).contains(&self.grace_seconds)
            || !(32..=10000).contains(&self.job_history)
            || !(1..=16).contains(&self.generation_history)
        {
            return Err(StoreError::Config("invalid lifecycle policy".into()));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Stage {
    pub sync: String,
    pub generation: u64,
    pub checkpoint: u64,
    pub attempt: u64,
    pub location: String,
}

fn corrupt() -> StoreError {
    StoreError::Corrupt("invalid lifecycle record".into())
}

fn number(v: &Value, key: &str) -> Result<u64, StoreError> {
    v[key].as_u64().ok_or_else(corrupt)
}

fn write(
    scope: &str,
    key: &str,
    revision: Option<u64>,
    value: Value,
    sort_key: i64,
) -> RecordMutation {
    RecordMutation::Write(RecordWrite {
        scope: scope.into(),
        key: key.into(),
        value,
        sort_key,
        expected: revision.map_or(ExpectedRevision::Missing, ExpectedRevision::Revision),
    })
}
fn delete(r: &Record) -> RecordMutation {
    RecordMutation::Delete(DeleteRecord {
        scope: r.scope.clone(),
        key: r.key.clone(),
        expected: ExpectedRevision::Revision(r.revision),
    })
}

pub fn location(store: &S3ObjectStore) -> String {
    let c = store.config();
    sha256_hex(json!([c.bucket, c.prefix]).to_string().as_bytes())
}

impl Stage {
    pub fn token(&self) -> String {
        sha256_hex(json!(self).to_string().as_bytes())
    }

    pub fn current(sync: &Value, location: String) -> Result<Self, StoreError> {
        let run = &sync["runtime"];
        let checkpoint = number(&run["checkpoint"], "checkpointId")?
            .checked_add(1)
            .ok_or_else(corrupt)?;
        let attempt = number(run, "attempt")?;
        Ok(Self {
            sync: sync["id"].as_str().ok_or_else(corrupt)?.into(),
            generation: number(run, "generation")?,
            checkpoint,
            attempt: if checkpoint == 1 {
                sync["ranges"]["stageAttempt"].as_u64().unwrap_or(attempt)
            } else {
                attempt
            },
            location,
        })
    }

    /// Reserve the content and its metadata together. Concurrent range readers
    /// charge a shared sync quota, including uploads that die before PUT.
    pub async fn reserve(
        &self,
        db: &dyn RuntimeRecordsStore,
        policy: Policy,
        kind: &str,
        digest: &str,
        size: u64,
        handle: Option<RecordWrite>,
    ) -> Result<(), StoreError> {
        policy.validate()?;
        let key = format!("{}:{kind}:{digest}", self.token());
        let value = json!({"stage":self,"kind":kind,"digest":digest,"bytes":size,"scope":handle.as_ref().map(|h| &h.scope)});
        for retry in 0..32 {
            let usage = db.get_record(USAGE, &self.sync).await?;
            let sync = db.get_record(SYNC, &self.sync).await?.ok_or_else(corrupt)?;
            if Self::current(&sync.value, self.location.clone())? != *self
                || !sync.value["runtime"]["activeJobId"].is_string()
                || sync.value["runtime"]["pending"].is_object()
            {
                return Err(StoreError::Fenced("expired staging attempt".into()));
            }
            if let Some(existing) = db.get_record(ITEMS, &key).await? {
                if existing.value == value && existing.sort_key == 0 && handle.is_none() {
                    return Ok(());
                }
                return Err(corrupt());
            }
            let (bytes, items) = totals(usage.as_ref())?;
            let bytes = bytes.checked_add(size).ok_or_else(corrupt)?;
            let items = items.checked_add(1).ok_or_else(corrupt)?;
            if bytes > policy.max_bytes || items > policy.max_items {
                // Record the writer's limits even when its first allocation
                // fails during a rolling policy update. Never charge a denial.
                db.mutate_records(&[write(
                    USAGE,
                    &self.sync,
                    usage.map(|r| r.revision),
                    json!({"bytes":bytes-size,"items":items-1,"maxBytes":policy.max_bytes,
                           "maxItems":policy.max_items,"denied":true}),
                    0,
                )])
                .await?;
                return Err(StoreError::Unavailable("staging_quota_exceeded".into()));
            }
            let mut mutations = vec![
                write(
                    USAGE,
                    &self.sync,
                    usage.map(|r| r.revision),
                    json!({"bytes":bytes,"items":items,"maxBytes":policy.max_bytes,"maxItems":policy.max_items}),
                    0,
                ),
                write(ITEMS, &key, None, value.clone(), 0),
            ];
            if let Some(row) = &handle {
                mutations.push(RecordMutation::Write(row.clone()));
            }
            match db.mutate_records(&mutations).await {
                Ok(_) => return Ok(()),
                Err(StoreError::Fenced(_) | StoreError::Conflict(_)) => {
                    tokio::time::sleep(std::time::Duration::from_millis(1 + retry * 2)).await;
                }
                Err(e) => return Err(e),
            }
        }
        Err(StoreError::Unavailable("staging contention".into()))
    }
}

fn totals(usage: Option<&Record>) -> Result<(u64, u64), StoreError> {
    match usage {
        Some(r) => Ok((number(&r.value, "bytes")?, number(&r.value, "items")?)),
        None => Ok((0, 0)),
    }
}

// A missing or unreadable run is not evidence of retirement. Decisions and
// management.sync advance in one transaction. Read the monotone cursor first.
async fn obsolete(
    db: &dyn RuntimeRecordsStore,
    stage: &Stage,
    policy: Policy,
    now: i64,
) -> Result<bool, StoreError> {
    let row = db
        .get_record(SYNC, &stage.sync)
        .await?
        .ok_or_else(corrupt)?;
    let sync = &row.value;
    let run = &sync["runtime"];
    let generation = number(run, "generation")?;
    let checkpoint = number(&run["checkpoint"], "checkpointId")?;
    if generation < stage.generation
        || sync["id"] != stage.sync
        || run["checkpoint"]["runId"] != format!("sync-{}-g{}", stage.sync, generation)
    {
        return Err(corrupt());
    }
    if generation == stage.generation && checkpoint < stage.checkpoint {
        if checkpoint.checked_add(1) != Some(stage.checkpoint) {
            return Err(corrupt());
        }
        let current = Stage::current(sync, stage.location.clone())?;
        // A range plan pins its original namespace across worker retries.
        return Ok(current.attempt > stage.attempt
            || (current.attempt == stage.attempt
                && run["activeJobId"].is_null()
                && (stage.checkpoint > 1 || sync["ranges"].is_null())
                && sync["status"] == "failed"));
    }
    let key = format!("sync-{}-g{}", stage.sync, stage.generation);
    let old = generation - stage.generation >= policy.generation_history
        && checkpoint > 0
        && run["checkpoint"]["pendingOutput"] == false
        && run["pending"].is_null();
    let Some(history) = db.get_record("checkpoint.run", &key).await? else {
        // A confirmed rebaseline can supersede a failed first snapshot
        // before the generation has ever published its first decision.
        if generation > stage.generation
            && stage.checkpoint == 1
            && run["calibrations"].as_array().is_some_and(|entries| {
                entries.iter().any(|entry| {
                    entry["generation"].as_u64() == stage.generation.checked_add(1)
                        && entry.get("previousSourceHandle") == Some(&Value::Null)
                        && entry["previousStatus"] == "failed"
                })
            })
        {
            return Ok(true);
        }
        // Only an explicitly archived run may lose the last restore point.
        if !old {
            return Ok(false);
        }
        return Ok(db
            .get_record("lifecycle.archive", &stage.sync)
            .await?
            .is_some_and(|r| {
                r.value["through"]
                    .as_u64()
                    .is_some_and(|n| n >= stage.generation)
            }));
    };
    let h = &history.value;
    if h["sync_managed"] != true
        || h["run"]["task_id"] != stage.sync
        || h["run"]["run_id"] != key
        || number(&h["run"], "current_generation")? != stage.generation
    {
        return Err(corrupt());
    }
    let records = h["checkpoints"].as_object().ok_or_else(corrupt)?;
    let latest = number(&h["run"], "last_committed_checkpoint")?;
    if !records.contains_key(&latest.to_string()) {
        return Err(corrupt());
    }
    if old
        && !policy.dry_run
        && h["handles"]
            .as_object()
            .ok_or_else(corrupt)?
            .values()
            .all(|v| v["state"] == "committed")
        && now.saturating_sub(history.sort_key) >= policy.grace_seconds as i64 * 1000
    {
        if history.sort_key == 0 {
            db.mutate_records(&[write(
                &history.scope,
                &key,
                Some(history.revision),
                h.clone(),
                now,
            )])
            .await?;
            return Ok(false);
        }
        let archive = db.get_record("lifecycle.archive", &stage.sync).await?;
        let previous = archive
            .as_ref()
            .and_then(|v| v.value["through"].as_u64())
            .unwrap_or(0);
        let summary = json!({"through":previous.max(stage.generation),"run":key,"last":latest,
            "digest":crate::canonical_json_sha256_hex(h)?,"archivedAtMs":now});
        db.mutate_records(&[
            delete(&history),
            write(
                "lifecycle.archive",
                &stage.sync,
                archive.map(|r| r.revision),
                summary,
                now,
            ),
        ])
        .await?;
        return Ok(true);
    }
    Ok(latest > stage.checkpoint && !records.contains_key(&stage.checkpoint.to_string()))
}

#[derive(Debug, Default, Serialize)]
pub struct Sweep {
    pub scanned: usize,
    pub eligible: usize,
    pub removed: usize,
    pub released_bytes: u64,
}

pub async fn sweep(
    db: &dyn RuntimeRecordsStore,
    store: &S3ObjectStore,
    policy: Policy,
    offset: &mut u64,
    now_ms: i64,
) -> Result<Sweep, StoreError> {
    policy.validate()?;
    let mut report = Sweep::default();
    let page = db
        .list_records(ITEMS, "", RecordOrder::OrdinalAscending, 64, *offset)
        .await?;
    let location = location(store);
    let mut decisions = std::collections::HashMap::new();
    for item in &page {
        report.scanned += 1;
        let v = &item.value;
        let stage: Stage = serde_json::from_value(v["stage"].clone()).map_err(|_| corrupt())?;
        let kind = v["kind"].as_str().ok_or_else(corrupt)?;
        let digest = v["digest"].as_str().ok_or_else(corrupt)?;
        let size = number(v, "bytes")?;
        if item.key != format!("{}:{kind}:{digest}", stage.token()) || stage.location != location {
            return Err(corrupt());
        }
        // Re-evaluate on each page, sharing one consistent decision across
        // all chunks of the same immutable attempt within this page.
        let token = stage.token();
        let eligible = match decisions.get(&token) {
            Some(&value) => value,
            None => {
                let value = obsolete(db, &stage, policy, now_ms).await?;
                decisions.insert(token, value);
                value
            }
        };
        if !eligible {
            continue;
        }
        report.eligible += 1;
        if policy.dry_run {
            continue;
        }
        if item.sort_key == 0 {
            db.mutate_records(&[write(
                ITEMS,
                &item.key,
                Some(item.revision),
                v.clone(),
                now_ms,
            )])
            .await?;
            continue;
        }
        if now_ms.saturating_sub(item.sort_key) < policy.grace_seconds as i64 * 1000 {
            continue;
        }
        let mut mutations = vec![delete(item)];
        if kind == "handle" {
            let scope = v["scope"].as_str().ok_or_else(corrupt)?;
            if !scope.ends_with(".handles") {
                return Err(corrupt());
            }
            let handle = db.get_record(scope, digest).await?.ok_or_else(corrupt)?;
            if handle.value["stage"] != stage.token() || handle.value["body"]["handle"] != digest {
                return Err(corrupt());
            }
            mutations.push(delete(&handle));
        } else {
            store
                .retire_staged(
                    &stage.token(),
                    ObjectKind::parse(kind).ok_or_else(corrupt)?,
                    digest,
                )
                .await?;
        }
        let usage = db
            .get_record(USAGE, &stage.sync)
            .await?
            .ok_or_else(corrupt)?;
        let (bytes, items) = totals(Some(&usage))?;
        let mut next = usage.value;
        next["bytes"] = json!(bytes.checked_sub(size).ok_or_else(corrupt)?);
        next["items"] = json!(items.checked_sub(1).ok_or_else(corrupt)?);
        mutations.push(write(USAGE, &stage.sync, Some(usage.revision), next, 0));
        match db.mutate_records(&mutations).await {
            Ok(_) => {
                report.removed += 1;
                report.released_bytes += size;
            }
            Err(StoreError::Fenced(_) | StoreError::Conflict(_)) => continue,
            Err(e) => return Err(e),
        }
    }
    *offset = if page.len() < 64 {
        0
    } else {
        *offset + (report.scanned - report.removed) as u64
    };
    Ok(report)
}
