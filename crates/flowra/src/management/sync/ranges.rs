//! Persist the source barrier before dispatch. Only a successful merge may
//! enter the normal single-table checkpoint / sink transaction.
use super::*;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Progress {
    #[serde(
        default,
        rename = "stageAttempt",
        skip_serializing_if = "Option::is_none"
    )]
    stage_attempt: Option<u64>,
    plan: Value,
    parts: Vec<Option<String>>,
}

impl Progress {
    pub(super) fn reading(&self) -> bool {
        self.parts.iter().any(Option::is_none)
    }

    pub(super) fn matches_merge(&self, snapshot: &Value) -> bool {
        !self.reading()
            && snapshot["planDigest"] == self.plan["digest"]
            && snapshot["schemaDigest"] == self.plan["schemaDigest"]
            && snapshot["low"] == self.plan["low"]
            && snapshot["shardCount"] == self.plan["count"]
    }
}

pub(super) fn accept_plan(record: &mut SyncRecord, result: &Value) -> Result<(), String> {
    let plan = &result["snapshot"]["plan"];
    let count = plan["count"].as_u64().unwrap_or(0);
    if plan["version"] != 1
        || count == 0
        || count > u64::from(record.range_shards)
        || !hex_digest(&plan["digest"])
        || !hex_digest(&plan["schemaDigest"])
        || !plan["low"].is_object()
        || plan["cuts"]
            .as_array()
            .is_none_or(|cuts| cuts.len() + 1 != count as usize)
        || plan.to_string().len() > 8192
    {
        return Err("invalid_range_plan".into());
    }
    record.ranges = Some(Progress {
        stage_attempt: Some(record.runtime.attempt),
        plan: plan.clone(),
        parts: vec![None; count as usize],
    });
    Ok(())
}

fn hex_digest(value: &Value) -> bool {
    value.as_str().is_some_and(|s| {
        s.len() == 64
            && s.bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    })
}

pub(super) fn input(record: &SyncRecord, step: ActiveStep, index: usize) -> Value {
    let mut input = json!({"snapshotId":record.runtime.snapshot_id});
    if record.range_shards > 1 && step == ActiveStep::SourceBase {
        input["rangePlan"] = match &record.ranges {
            None => json!({"version":1,"stage":"plan","count":record.range_shards}),
            Some(p) if p.reading() => {
                json!({"version":1,"stage":"read","plan":p.plan,"index":index})
            }
            Some(p) => json!({"version":1,"stage":"merge","plan":p.plan,"parts":p.parts}),
        };
    }
    input
}

fn range_id(base: &str, index: usize) -> String {
    if index == 0 {
        base.to_owned()
    } else {
        format!("{base}.r{index}")
    }
}

// The Worker reconstructs the exact input from the persisted plan and job ID.
// A changed index, stale generation or completed slot is never dispatched.
pub(super) fn slot(record: &SyncRecord, job_id: &str) -> Option<usize> {
    let base = record.runtime.active_job_id.as_deref()?;
    if let Some(p) = &record.ranges
        && p.reading()
        && record.runtime.active_step == Some(ActiveStep::SourceBase)
    {
        return p
            .parts
            .iter()
            .enumerate()
            .find_map(|(i, part)| (part.is_none() && range_id(base, i) == job_id).then_some(i));
    }
    (base == job_id).then_some(0)
}

pub(super) fn submit(
    runtime: &Runtime,
    record: &SyncRecord,
    base: &str,
    run: &crate::plugin::PluginRun,
    index: usize,
) -> Result<(), String> {
    let mut job = run.clone();
    job.input = input(record, ActiveStep::SourceBase, index);
    submit_run(runtime, record, &range_id(base, index), job).map(|_| ())
}

pub(super) fn dispatch(
    runtime: &Runtime,
    record: &SyncRecord,
    base: &str,
    run: crate::plugin::PluginRun,
) -> Result<(), String> {
    if let Some(p) = &record.ranges
        && p.reading()
        && record.runtime.active_step == Some(ActiveStep::SourceBase)
    {
        for (i, part) in p.parts.iter().enumerate() {
            if part.is_none() {
                submit(runtime, record, base, &run, i)?;
            }
        }
        return Ok(());
    }
    submit_run(runtime, record, base, run).map(|_| ())
}

pub(super) fn poll(
    runtime: &Runtime,
    record: &mut SyncRecord,
    base: &str,
    now: u64,
) -> Result<bool, String> {
    let mut dirty = false;
    let count = record
        .ranges
        .as_ref()
        .ok_or("missing_range_plan")?
        .parts
        .len();
    for i in 0..count {
        let id = range_id(base, i);
        if slot(record, &id).is_none() {
            continue;
        }
        let event = runtime.execute(Command::Status(id.clone()))?;
        if event["event"] == "rejected" && event["reason"] == "job_not_found" {
            let run =
                build_source_submit(runtime, record, ActiveStep::SourceBase).map_err(|e| e.code)?;
            if record
                .source
                .as_ref()
                .and_then(|s| s.plugin.digest.as_ref())
                != Some(&run.plugin.digest)
            {
                return Err("artifact_mismatch".into());
            }
            submit(runtime, record, base, &run, i)?;
            continue;
        }
        match event["state"].as_str() {
            Some("Completed") => {
                let part = &event["result"]["snapshot"]["part"];
                if !hex_digest(part) {
                    return Err("invalid_range_part".into());
                }
                let p = record.ranges.as_mut().ok_or("missing_range_plan")?;
                p.parts[i] = part.as_str().map(str::to_owned);
                record.history_push(
                    now,
                    "range_completed",
                    Some(format!("主键分片 {}/{}", i + 1, count)),
                    Some(&id),
                );
                dirty = true;
            }
            Some("Failed" | "Cancelled") => {
                let mut error = error_from_job(&event, ActiveStep::SourceBase, now);
                error.job_id = Some(id);
                fail_record(record, error, now);
                return Ok(true);
            }
            _ => {}
        }
    }
    if !record.ranges.as_ref().is_some_and(Progress::reading) {
        record.runtime.active_job_id = None;
        record.runtime.active_step = None;
    }
    Ok(dirty)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn range_orders_bind_every_slot_and_the_final_checkpoint() {
        let mut r = SyncRecord::new("range", "admin", 1);
        r.range_shards = 2;
        let step = ActiveStep::SourceBase;
        let id = job_id_for(&r, 1, step);
        r.runtime.active_step = Some(step);
        r.runtime.active_job_id = Some(id.clone());
        let plan = json!({"version":1,"count":2,"digest":"a".repeat(64),"schemaDigest":"b".repeat(64),
            "low":{"offset":10},"cuts":["0"]});
        assert_eq!(input(&r, step, 0)["rangePlan"]["stage"], "plan");
        assert!(accept_plan(&mut r, &json!({"snapshot":{"handle":"legacy"}})).is_err());
        accept_plan(&mut r, &json!({"snapshot":{"plan":plan}})).unwrap();
        assert_eq!(slot(&r, &format!("{id}.r1")), Some(1));
        assert_eq!(slot(&r, &format!("{id}.r2")), None);
        assert_eq!(input(&r, step, 1)["rangePlan"]["index"], 1);
        let mut snapshot = json!({"planDigest":plan["digest"],"schemaDigest":plan["schemaDigest"],
            "low":plan["low"],"shardCount":2});
        r.ranges.as_mut().unwrap().parts[1] = Some("c".repeat(64));
        assert_eq!(slot(&r, &format!("{id}.r1")), None);
        assert!(!r.ranges.as_ref().unwrap().matches_merge(&snapshot));
        r.ranges.as_mut().unwrap().parts[0] = Some("d".repeat(64));
        let restored: SyncRecord =
            serde_json::from_value(serde_json::to_value(&r).unwrap()).unwrap();
        assert_eq!(
            input(&restored, step, 0)["rangePlan"]["parts"],
            json!(["d".repeat(64), "c".repeat(64)])
        );
        assert!(restored.ranges.as_ref().unwrap().matches_merge(&snapshot));
        snapshot["planDigest"] = json!("e".repeat(64));
        assert!(!restored.ranges.as_ref().unwrap().matches_merge(&snapshot));
    }
}
