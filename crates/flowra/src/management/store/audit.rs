//! Archive complete decimal key ranges. The shared index and row removal
//! commit atomically after a verified, content-addressed external write.
use super::{Backend, EVENT, EventRecord, META, Store};
use crate::storage::SharedBackend;
use flowra_store::{
    DeleteRecord, ExpectedRevision, Record, RecordMutation, RecordOrder, RecordWrite, sha256_hex,
};
use serde_json::{Value, json};

const INDEX: &str = "management.audit.archive";
const FORMAT: &str = "flowra.audit.v1";
const UNKNOWN: &str = "audit_result_unknown";
const CORRUPT: &str = "audit_archive_corrupt";

pub(super) fn value(seq: u64, e: &EventRecord) -> Value {
    json!({"seq":seq,"timestampMs":e.timestamp_ms,"identity":e.identity,"operation":e.operation,
           "requestId":e.request_id,"resourceType":e.resource_type,"resourceId":e.resource_id,
           "outcome":e.outcome,"detail":e.detail,"dryRun":e.dry_run})
}

pub(super) fn sequence(record: Option<&Record>) -> Result<u64, &'static str> {
    record.map_or(Ok(0), |r| {
        r.value
            .as_u64()
            .filter(|v| *v <= i64::MAX as u64)
            .ok_or(CORRUPT)
    })
}
fn counter(db: &SharedBackend, key: &str) -> Result<Option<Record>, &'static str> {
    db.get_record(META, key).map_err(|_| "audit_unavailable")
}
pub(super) fn head(db: &SharedBackend) -> Result<u64, &'static str> {
    sequence(counter(db, "event_seq")?.as_ref())
}

impl Store {
    pub(in crate::management) fn reserve_audit(
        &mut self,
        mut pending: EventRecord,
    ) -> Result<(), &'static str> {
        if !matches!(&self.backend, Backend::Shared(db) if db.audit.is_some()) {
            return Ok(());
        }
        if self.reserved_event.is_some() {
            return Err("audit_reservation_unfinished");
        }
        pending.outcome = "error".into();
        pending.detail = Some(UNKNOWN.into());
        self.reserved_event = Some(self.record_event(&pending)?);
        Ok(())
    }
    pub(in crate::management) fn audit_stats(&self) -> Result<Option<Value>, &'static str> {
        let Backend::Shared(db) = &self.backend else {
            return Ok(None);
        };
        let Some(policy) = db.audit else {
            return Ok(None);
        };
        let archived = sequence(counter(db, "audit_archived")?.as_ref())?;
        let current = head(db)?;
        let hot = current.checked_sub(archived).ok_or(CORRUPT)?;
        Ok(Some(
            json!({"events":current,"archived":archived,"hot":hot,"capacity":policy.max_events,
            "eligible":hot.saturating_sub(policy.hot_events),"dryRun":u8::from(policy.dry_run),
            "warning":u8::from(current>=policy.max_events-policy.max_events/5 || hot>policy.hot_events+100)}),
        ))
    }
}

fn prefix(seq: u64) -> String {
    format!("{:018}", seq / 100)
}

fn rows(db: &SharedBackend, seq: u64) -> Result<Vec<Record>, &'static str> {
    db.list_records(EVENT, &prefix(seq), RecordOrder::OrdinalAscending, 100, 0)
        .map_err(|_| "audit_unavailable")
}

pub(super) fn page(db: &SharedBackend, seq: u64) -> Result<Vec<Value>, &'static str> {
    let group = seq / 100;
    let first = (group * 100).max(1);
    let last = group * 100 + 99;
    // If the sweep wins between the two reads, an empty hot range is
    // resolved from the index. Never skip over a missing sequence.
    let hot = rows(db, seq)?;
    let values: Vec<Value> = if hot.is_empty() {
        let entry = db
            .get_record(INDEX, &prefix(seq))
            .map_err(|_| "audit_unavailable")?
            .ok_or("audit_gap")?;
        let digest = entry.value["sha256"].as_str().ok_or(CORRUPT)?;
        let data = db
            .audit_object(digest, None)
            .map_err(|_| "audit_archive_unavailable")?;
        if sha256_hex(&data) != digest {
            return Err(CORRUPT);
        }
        let mut block: Value = serde_json::from_slice(&data).map_err(|_| CORRUPT)?;
        if block["format"] != FORMAT
            || block["first"] != first
            || block["last"] != last
            || block["events"].as_array().map(Vec::len) != Some((last - first + 1) as usize)
        {
            return Err(CORRUPT);
        }
        serde_json::from_value(block["events"].take()).map_err(|_| CORRUPT)?
    } else {
        hot.into_iter().map(|r| r.value).collect()
    };
    if !values
        .iter()
        .enumerate()
        .all(|(i, v)| v["seq"] == first + i as u64)
        || values
            .last()
            .and_then(|v| v["seq"].as_u64())
            .is_none_or(|n| n < seq)
    {
        return Err("audit_gap");
    }
    Ok(values)
}

pub(super) fn event(db: &SharedBackend, seq: u64) -> Result<Option<Value>, &'static str> {
    if seq == 0 || seq > head(db)? {
        return Ok(None);
    }
    page(db, seq)?
        .into_iter()
        .find(|e| e["seq"] == seq)
        .map(Some)
        .ok_or("audit_gap")
}

pub(in crate::management) fn archive_events(db: &SharedBackend) -> Result<u64, &'static str> {
    let Some(policy) = db.audit else { return Ok(0) };
    let marker = counter(db, "audit_archived")?;
    let archived = sequence(marker.as_ref())?;
    let first = archived + 1;
    let last = first / 100 * 100 + 99;
    let current = head(db)?;
    if archived > current || (archived != 0 && archived % 100 != 99) {
        return Err(CORRUPT);
    }
    if last > current.saturating_sub(policy.hot_events) {
        return Ok(0);
    }
    let hot = rows(db, first)?;
    if hot.len() as u64 != last - first + 1
        || !hot.iter().enumerate().all(|(i, r)| {
            let seq = first + i as u64;
            r.value["seq"] == seq && r.key == format!("{seq:020}")
        })
    {
        return Err("audit_gap");
    }
    // An in-progress request is never silently reclassified as successful.
    // Preserve an unknown result verbatim after one day, including on restart.
    let now = crate::runtime::unix_ms();
    if hot.iter().any(|r| {
        r.value["detail"] == UNKNOWN
            && r.value["timestampMs"]
                .as_u64()
                .is_none_or(|ts| now.saturating_sub(ts) < 86_400_000)
    }) {
        return Ok(0);
    }
    let data = serde_json::to_vec(&json!({"format":FORMAT,"first":first,"last":last,
        "events":hot.iter().map(|r|&r.value).collect::<Vec<_>>()}))
    .map_err(|_| CORRUPT)?;
    let digest = sha256_hex(&data);
    let count = hot.len() as u64;
    if policy.dry_run {
        return Ok(count);
    }
    if db
        .audit_object(&digest, Some(&data))
        .map_err(|_| "audit_archive_unavailable")?
        != data
    {
        return Err(CORRUPT);
    }
    let mut changes = vec![
        RecordMutation::Write(RecordWrite {
            scope: META.into(),
            key: "audit_archived".into(),
            expected: marker.map_or(ExpectedRevision::Missing, |r| {
                ExpectedRevision::Revision(r.revision)
            }),
            sort_key: 0,
            value: json!(last),
        }),
        RecordMutation::Write(RecordWrite {
            scope: INDEX.into(),
            key: prefix(first),
            expected: ExpectedRevision::Missing,
            sort_key: last as i64,
            value: json!({"sha256":digest,"bytes":data.len()}),
        }),
    ];
    changes.extend(hot.into_iter().map(|r| {
        RecordMutation::Delete(DeleteRecord {
            scope: r.scope,
            key: r.key,
            expected: ExpectedRevision::Revision(r.revision),
        })
    }));
    db.mutate_records(&changes)
        .map_err(|_| "audit_archive_commit_failed")?;
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{AuditPolicy, test_support::memory_backend};
    use std::sync::Arc;

    fn example() -> EventRecord {
        EventRecord {
            timestamp_ms: crate::runtime::unix_ms(),
            identity: "viewer".into(),
            operation: "events.list".into(),
            request_id: Some("req".into()),
            resource_type: None,
            resource_id: None,
            outcome: "ok".into(),
            detail: None,
            dry_run: false,
        }
    }

    #[test]
    fn pending_then_dry_run_then_archive_and_restart() {
        let mut db = memory_backend();
        Arc::get_mut(&mut db).unwrap().audit = Some(AuditPolicy {
            hot_events: 100,
            max_events: 200,
            dry_run: true,
        });
        let mut caller = Store::open_shared(db.clone(), None).unwrap();
        caller.reserve_audit(example()).unwrap();
        assert!(
            caller
                .list_events(0, None, None, None, 1)
                .unwrap()
                .0
                .is_empty()
        );
        let mut writer = Store::open_shared(db.clone(), None).unwrap();
        assert_eq!(writer.get_event(1).unwrap().unwrap()["detail"], UNKNOWN);
        for seq in 2..=200 {
            assert_eq!(writer.record_event(&example()).unwrap(), seq);
        }
        assert_eq!(
            writer.reserve_audit(example()),
            Err("audit_capacity_exhausted")
        );
        assert_eq!(archive_events(&db), Ok(0));
        assert_eq!(caller.record_event(&example()), Ok(1));
        assert_eq!(archive_events(&db), Ok(99));
        assert_eq!(rows(&db, 1).unwrap().len(), 99);
        drop((caller, writer));
        Arc::get_mut(&mut db)
            .unwrap()
            .audit
            .as_mut()
            .unwrap()
            .dry_run = false;
        assert_eq!(archive_events(&db), Ok(99));
        assert_eq!(archive_events(&db), Ok(0));
        assert!(rows(&db, 1).unwrap().is_empty());
        let reader = Store::open_shared(db.clone(), None).unwrap();
        let stats = reader.audit_stats().unwrap().unwrap();
        assert_eq!(stats["hot"], 101);
        assert_eq!(stats["warning"], 1);
        assert_eq!(reader.get_event(1).unwrap().unwrap()["outcome"], "ok");
        let (events, more) = reader
            .list_events(98, Some("viewer"), None, Some("ok"), 2)
            .unwrap();
        assert!(more);
        assert_eq!(events[0]["seq"], 99);
        assert_eq!(events[1]["seq"], 100);
        assert!(!reader.list_events(198, None, None, None, 2).unwrap().1);
        db.mutate_records(&[RecordMutation::Write(RecordWrite {
            scope: INDEX.into(),
            key: prefix(1),
            expected: ExpectedRevision::Revision(1),
            sort_key: 99,
            value: json!({"sha256":"0".repeat(64)}),
        })])
        .unwrap();
        assert!(reader.get_event(1).is_err());
        assert!(reader.list_events(0, None, None, None, 10).is_err());
        assert!(reader.get_event(100).unwrap().is_some());
    }
}
