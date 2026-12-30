//! T05 read-only job trace: one bounded projection across scheduler, managed
//! sync, checkpoints and the audit stream. No write path lives here.

use super::server::{ApiError, Caller};
use super::store::Store;
use super::sync as sync_tasks;
use crate::console::Command;
use crate::runtime::{Runtime, unix_ms};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

const TRACE_SCHEMA: &str = "flowra.job-trace@1";
const MAX_JOB_SCAN: usize = 4_096;
const MAX_ATTEMPTS: usize = 12;
const MAX_AUDIT_RESOURCE_EVENTS: usize = 20;
const MAX_AUDIT_SCAN_PER_RESOURCE: usize = 1_000;
const MAX_TIMELINE: usize = 60;

fn text<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value.get(key).and_then(Value::as_str)
}

fn terminal(state: &str) -> bool {
    matches!(state, "Completed" | "Failed" | "Cancelled")
}

fn step_label(step: &str) -> &'static str {
    match step {
        "srcbase" => "源全量读取",
        "srcinc" => "源增量读取",
        "sinkbase" => "目标基线写入",
        "sinkinc" => "目标增量写入",
        "sinkreb" => "目标校准对账",
        _ => "插件执行",
    }
}

fn parse_attempt(sync_id: &str, job_id: &str) -> Option<(u64, u64, String)> {
    // Managed job ids are `s-{syncId}-{generation}-{attempt}-{step}`. The
    // legacy `-g`/`-a` markers were never part of the controller format.
    let prefix = format!("s-{sync_id}-");
    let rest = job_id.strip_prefix(&prefix)?;
    let mut parts = rest.splitn(3, '-');
    let generation = parts.next()?;
    let attempt = parts.next()?;
    let step = parts.next()?;
    if step.is_empty() {
        return None;
    }
    Some((
        generation.parse().ok()?,
        attempt.parse().ok()?,
        step.to_owned(),
    ))
}

fn assignment_workers(job: &Value, field: &str) -> Vec<String> {
    let mut workers: Vec<String> = job
        .get(field)
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|binding| binding.get("worker").and_then(Value::as_str))
        .map(str::to_owned)
        .collect();
    workers.sort();
    workers.dedup();
    workers
}

fn current_job_id(sync: &Value, history: &[Value]) -> Option<String> {
    let progress = &sync["progress"];
    if let Some(active) = text(progress, "activeJobId") {
        return Some(active.to_owned());
    }
    if text(sync, "status") == Some("failed")
        && let Some(job_id) = progress["lastError"]["jobId"].as_str()
    {
        return Some(job_id.to_owned());
    }
    history
        .iter()
        .rev()
        .find_map(|entry| text(entry, "jobId").map(str::to_owned))
}

fn job_attempt_view(
    job: &Value,
    sync_id: Option<&str>,
    current: Option<&str>,
    sync_generation: Option<u64>,
    sync_attempt: Option<u64>,
    submitted_at_ms: Option<u64>,
) -> Value {
    let job_id = text(job, "job_id").unwrap_or_default();
    let state = text(job, "state").unwrap_or("Unknown");
    let parsed = sync_id.and_then(|id| parse_attempt(id, job_id));
    let (generation, attempt, step) = match parsed {
        Some((generation, attempt, step)) => (Some(generation), Some(attempt), Some(step)),
        None => (None, None, None),
    };
    let is_current = current == Some(job_id);
    let older = match (generation, sync_generation, attempt, sync_attempt) {
        (Some(g), Some(want_gen), _, _) if g < want_gen => true,
        (Some(g), Some(want_gen), Some(att), Some(want_att)) if g == want_gen && att < want_att => {
            true
        }
        (Some(g), Some(want_gen), _, _) if g > want_gen => true,
        _ => false,
    };
    json!({
        "jobId": job_id,
        "state": state,
        "terminal": terminal(state),
        "generation": generation,
        "attempt": attempt,
        "step": step,
        "stepLabel": step.as_deref().map(step_label),
        "submittedAtMs": submitted_at_ms,
        "enqueuedAtMs": job.get("enqueuedAtMs").cloned().unwrap_or(Value::Null),
        "waitedMs": job.get("waitedMs").cloned().unwrap_or(Value::Null),
        "workers": assignment_workers(job, "assignments"),
        "previousWorkers": assignment_workers(job, "previous"),
        "current": is_current,
        "stale": !is_current || older,
        "error": job.get("error").cloned().unwrap_or(Value::Null),
        "plugin": job.get("plugin").cloned().unwrap_or(Value::Null),
    })
}

fn job_status(runtime: &Runtime, job_id: &str) -> Option<Value> {
    match runtime.execute(Command::Status(job_id.to_owned())) {
        Ok(value) if value["event"] == "job" => Some(value),
        _ => None,
    }
}

fn recent_audit(
    store: &Store,
    resource_type: &str,
    resource_id: &str,
    keep: usize,
) -> Result<(Vec<Value>, bool, usize), &'static str> {
    let mut kept: VecDeque<Value> = VecDeque::new();
    let mut cursor = 0_u64;
    let mut scanned = 0_usize;
    let mut truncated = false;
    loop {
        let (items, more) = store.list_events_filtered(
            cursor,
            None,
            None,
            None,
            Some(resource_type),
            Some(resource_id),
            200,
        )?;
        if items.is_empty() {
            break;
        }
        for item in &items {
            if let Some(seq) = item["seq"].as_u64() {
                cursor = cursor.max(seq);
            }
            kept.push_back(item.clone());
            if kept.len() > keep {
                kept.pop_front();
            }
        }
        scanned += items.len();
        if !more {
            break;
        }
        if scanned >= MAX_AUDIT_SCAN_PER_RESOURCE {
            truncated = true;
            break;
        }
    }
    Ok((kept.into_iter().collect(), truncated, scanned))
}

fn operations_view(
    store: &Store,
    caller: &Caller,
    job_id: &str,
    sync: Option<&Value>,
) -> (Value, Vec<Value>, usize, bool) {
    if !caller.can_read_audit() {
        return (
            json!({
                "available": false,
                "items": [],
                "note": "当前身份无权读取操作与审计记录（仅管理员或未受限只读身份可见）；这不影响读取任务、检查点和失败原因。",
            }),
            Vec::new(),
            0,
            false,
        );
    }
    let mut resources: Vec<(&str, String)> = vec![("job", job_id.to_owned())];
    if let Some(sync) = sync {
        if let Some(id) = text(sync, "id") {
            resources.push(("sync", id.to_owned()));
        }
        if let Some(parent) = text(sync, "groupParent")
            && parent != text(sync, "id").unwrap_or_default()
        {
            resources.push(("sync", parent.to_owned()));
        }
    }
    let mut merged: BTreeMap<u64, Value> = BTreeMap::new();
    let mut scanned = 0_usize;
    let mut truncated = false;
    for (kind, id) in &resources {
        match recent_audit(store, kind, id, MAX_AUDIT_RESOURCE_EVENTS * 3) {
            Ok((items, cut, count)) => {
                scanned += count;
                truncated |= cut;
                for item in items {
                    if read_only_operation(text(&item, "operation").unwrap_or_default()) {
                        continue;
                    }
                    if let Some(seq) = item["seq"].as_u64() {
                        merged.insert(seq, item);
                    }
                }
            }
            Err(_) => {
                return (
                    json!({
                        "available": false,
                        "items": [],
                        "note": "审计记录暂时不可读；作业、同步和检查点状态不受影响。",
                    }),
                    Vec::new(),
                    scanned,
                    false,
                );
            }
        }
    }
    let mut items: Vec<Value> = merged.into_values().collect();
    items.sort_by(|left, right| {
        right["seq"]
            .as_u64()
            .cmp(&left["seq"].as_u64())
            .then_with(|| text(right, "timestampMs").cmp(&text(left, "timestampMs")))
    });
    items.truncate(MAX_AUDIT_RESOURCE_EVENTS);
    let available = true;
    let note = if truncated {
        "操作记录按资源匹配并限制扫描与显示条数；较早记录可能未包含，请到审计中心查看完整记录。"
    } else {
        "操作记录来自同一管理审计流，按作业、同步成员与同步组匹配，最多显示最近 20 条；读取任务本身不会写入这里。"
    };
    (
        json!({"available": available, "items": items, "scanned": scanned, "truncated": truncated, "note": note}),
        items.clone(),
        scanned,
        truncated,
    )
}

#[allow(clippy::too_many_arguments)]
fn action(
    id: &str,
    label: &str,
    allowed: bool,
    reason: &str,
    precondition: &str,
    effect: &str,
    requires: &str,
    confirmation: &str,
    target_sync_id: Option<&str>,
    scope_digest: Option<&str>,
) -> Value {
    json!({
        "id": id,
        "label": label,
        "allowed": allowed,
        "reason": reason,
        "precondition": precondition,
        "effect": effect,
        "requires": requires,
        "confirmation": confirmation,
        "targetSyncId": target_sync_id,
        "scopeDigest": scope_digest,
    })
}

fn read_only_operation(operation: &str) -> bool {
    operation.starts_with("resources.")
        || matches!(
            operation,
            "capabilities"
                | "capabilities.describe"
                | "runs.status"
                | "jobs.queue"
                | "jobs.validate"
                | "process.health"
                | "process.observe"
                | "security.status"
                | "syncs.diagnose"
                | "plans.validate"
                | "plans.shards"
                | "events.list"
                | "operations.status"
        )
}

fn actions_for(
    job: &Value,
    sync: Option<&Value>,
    group: Option<&Value>,
    stale: bool,
    pending_output: bool,
    checkpoint_enabled: bool,
) -> Vec<Value> {
    let mut actions = Vec::new();
    let job_state = text(job, "state").unwrap_or_default();
    let stale_reason = "旧代次/旧尝试仅只读：请打开当前同步任务或最新尝试执行恢复操作。";
    if let Some(sync) = sync {
        let status = text(sync, "status").unwrap_or("unknown");
        let sync_id = text(sync, "id").unwrap_or_default();
        let retired = !sync["retirement"].is_null();
        let has_lifecycle = !sync["lifecycle"].is_null();
        let group_parent = text(sync, "groupParent");
        let parent = group_parent.and(group);
        let parent_status = parent.and_then(|value| text(value, "status"));
        let parent_retired = parent.is_some_and(|value| !value["retirement"].is_null());
        let parent_has_lifecycle = parent.is_some_and(|value| !value["lifecycle"].is_null());
        let parent_pending = parent.is_some_and(|value| {
            value["progress"]["checkpoint"]["pendingOutput"] == true
                || value["members"].as_array().is_some_and(|members| {
                    members.iter().any(|member| {
                        member["pendingOutput"] == true || !member["progress"]["pending"].is_null()
                    })
                })
        });
        let any_pending = !sync["progress"]["pending"].is_null()
            || sync["progress"]["checkpoint"]["pendingOutput"] == true
            || pending_output
            || parent_pending;

        let pause_allowed = !stale && !retired && status == "running";
        let pause_reason = if stale {
            stale_reason
        } else if retired {
            "任务已停止或位于回收站，不能暂停。"
        } else if status == "pausing" {
            "已请求暂停，正在等待当前批次完成目标提交。"
        } else if status != "running" {
            "只有运行中的任务可以暂停。"
        } else {
            ""
        };
        actions.push(action(
            "pause",
            "暂停",
            pause_allowed,
            pause_reason,
            "任务正在运行；暂停只停止拉取新批次。",
            "已读取并在途的批次仍会先完成目标提交再进入“已暂停”；不会丢弃源批次或已提交决议。",
            "syncs.pause",
            "dialog",
            Some(sync_id),
            None,
        ));

        let failed_without_checkpoint = status == "failed" && !checkpoint_enabled;
        let resume_allowed = !stale
            && !retired
            && (status == "paused" || (status == "failed" && checkpoint_enabled));
        let resume_label = if status == "failed" && pending_output {
            "按原决议重试"
        } else if status == "failed" {
            "修复后重试"
        } else {
            "恢复同步"
        };
        let resume_reason = if stale {
            stale_reason
        } else if retired {
            "任务已停止或位于回收站；需先按原身份接管。"
        } else if failed_without_checkpoint {
            "任务失败且没有可重试的持久检查点；请打开同步任务诊断并按需校准。"
        } else if status == "running" {
            "任务已在运行。"
        } else if !matches!(status, "paused" | "failed") {
            "只有已暂停或失败且保留持久检查点的任务可以恢复/重试。"
        } else {
            ""
        };
        let resume_effect = if status == "failed" && pending_output {
            "沿用原提交决议、目标表与批次句柄，只重试该待确认批次；不会新建批次，也不会越过未确认输出。"
        } else {
            "从最后已提交的源句柄继续；不会跳过源变更或重复提交已确认批次。"
        };
        actions.push(action(
            "resume",
            resume_label,
            resume_allowed,
            resume_reason,
            if pending_output {
                "任务失败且存在“输出待确认”的持久提交决议与批次句柄。"
            } else {
                "任务已暂停，或失败但保留可重试的持久检查点。"
            },
            resume_effect,
            "syncs.resume",
            "dialog",
            Some(sync_id),
            None,
        ));

        let stop_target = parent
            .and_then(|value| text(value, "id"))
            .unwrap_or(sync_id);
        let stop_digest = parent
            .and_then(|value| text(value, "scopeDigest"))
            .or_else(|| text(sync, "scopeDigest"));
        let stop_state = if parent.is_some() {
            parent_status.unwrap_or("unknown")
        } else {
            status
        };
        let stop_retired = if parent.is_some() {
            parent_retired
        } else {
            retired
        };
        let stop_lifecycle = if parent.is_some() {
            parent_has_lifecycle
        } else {
            has_lifecycle
        };
        let stop_allowed = !stale
            && !stop_retired
            && stop_lifecycle
            && matches!(stop_state, "paused" | "completed" | "failed")
            && !any_pending
            && group_parent.is_none_or(|_| parent.is_some());
        let stop_reason = if stale {
            stale_reason
        } else if stop_retired {
            "任务已停止或位于回收站。"
        } else if !stop_lifecycle {
            "当前任务未启用共享存储/排空停止能力；只能暂停或恢复。"
        } else if pending_output || any_pending {
            "存在在途批次或“输出待确认”批次；必须先完成目标确认，不能排空停止。"
        } else if !matches!(stop_state, "paused" | "completed" | "failed") {
            "需先暂停并等待安全暂停点（不再有在途批次）后才能排空停止。"
        } else if group_parent.is_some() && parent.is_none() {
            "无法读取同步组状态，暂不能排空停止。"
        } else {
            ""
        };
        actions.push(action(
            "stop",
            "排空并停止",
            stop_allowed,
            stop_reason,
            if parent.is_some() {
                "同步组内所有表均已暂停/完成/失败，无在途批次，且无待确认输出。"
            } else {
                "任务已暂停/完成/失败，无在途批次，且无待确认输出。"
            },
            if parent.is_some() {
                "按组范围原子排空并停止；不提交新批次，保留目标数据、去重账本、栅栏、检查点和审计。"
            } else {
                "不提交新批次，只停止写入并保留目标数据、去重账本、栅栏、检查点和审计。"
            },
            "syncs.stop",
            "confirm_token",
            Some(stop_target),
            stop_digest,
        ));
    }
    let cancel_allowed =
        !stale && !terminal(job_state) && job.get("run_id").is_some_and(|value| !value.is_null());
    let cancel_reason = if stale {
        stale_reason
    } else if terminal(job_state) {
        "作业已结束，无需取消。"
    } else {
        ""
    };
    actions.push(action(
        "cancel_job",
        "取消当前子作业",
        cancel_allowed,
        cancel_reason,
        "仅当前正在等待或执行的子作业可以取消。",
        "调度器取消该次执行；同步控制器会把受影响任务记为失败并保留既有检查点/决议，修复后按提示重试或校准。",
        "jobs.cancel",
        "dialog",
        None,
        None,
    ));
    actions
}

fn latency_view(sync: &Value, job: &Value) -> Value {
    let progress = &sync["progress"];
    let lag = &progress["lag"];
    let source = &progress["source"];
    let applied = &progress["applied"];
    let source_commit = lag["sourceCommitMs"].as_u64();
    let batch_finished = source["finishedAtMs"].as_u64();
    let confirmed = applied["lastCommitAtMs"].as_u64();
    let clock_invalid = lag["clockInvalid"].as_bool().unwrap_or(false);
    let batch_to_confirm = if clock_invalid {
        None
    } else {
        lag["endToEndLagMs"].as_u64()
    };
    let source_to_ack = if clock_invalid {
        None
    } else {
        lag["sourceToAckMs"].as_u64()
    };
    let commit_to_batch = source_commit
        .zip(batch_finished)
        .and_then(|(commit, batch)| batch.checked_sub(commit));
    let missing: Vec<&str> = [
        ("sourceCommitAtMs", source_commit.is_some()),
        ("sourceBatchFinishedAtMs", batch_finished.is_some()),
        ("targetConfirmedAtMs", confirmed.is_some()),
        ("sourceCommitToBatchMs", commit_to_batch.is_some()),
        ("batchToConfirmMs", batch_to_confirm.is_some()),
        ("sourceToAckMs", source_to_ack.is_some()),
    ]
    .into_iter()
    .filter(|(_, present)| !present)
    .map(|(name, _)| name)
    .collect();
    let job_state = text(job, "state").unwrap_or_default();
    let wait = if terminal(job_state) {
        json!({
            "enqueuedAtMs": job.get("enqueuedAtMs").cloned().unwrap_or(Value::Null),
            "waitedMs": null,
            "note": "调度器不持久化终态作业的完成时刻，不能从当前时间反推排队/执行耗时。",
        })
    } else {
        json!({
            "enqueuedAtMs": job.get("enqueuedAtMs").cloned().unwrap_or(Value::Null),
            "waitedMs": job.get("waitedMs").cloned().unwrap_or(Value::Null),
            "note": "等待时长为进行中作业的实时值。",
        })
    };
    json!({
        "state": lag["state"],
        "method": lag["method"],
        "clockInvalid": clock_invalid,
        "measuredAtMs": lag["measuredAtMs"],
        "sourceCommitAtMs": source_commit,
        "sourceBatchFinishedAtMs": batch_finished,
        "targetConfirmedAtMs": confirmed,
        "sourceCommitToBatchMs": commit_to_batch,
        "batchToConfirmMs": batch_to_confirm,
        "lastBatchToConfirmMs": lag["lastEndToEndLagMs"],
        "sourceToAckMs": source_to_ack,
        "sourceGapBytes": lag["sourceGapBytes"],
        "afterAckGapBytes": lag["afterAckGapBytes"],
        "backlogBatches": lag["backlogBatches"],
        "backlogChanges": lag["backlogChanges"],
        "missing": missing,
        "jobWait": wait,
        "note": "源提交时间来自源插件观测；批次耗时从源批次完成到目标确认，源提交到确认从最后一笔相关事务提交起算；时钟倒退时显示“时钟异常”，缺失项保持 null，不以 0 或当前时间补齐。",
    })
}

fn group_summary(parent: Option<&Value>, sync: &Value) -> Value {
    if let Some(parent) = parent {
        json!({
            "available": true,
            "id": parent["id"],
            "name": parent["name"],
            "status": parent["status"],
            "retirement": parent["retirement"],
            "total": parent["group"]["total"],
            "tables": parent["group"]["tables"],
            "scopeDigest": parent["scopeDigest"],
            "hasLifecycle": !parent["lifecycle"].is_null(),
            "group": parent["group"],
        })
    } else {
        json!({
            "available": false,
            "isGroupMember": sync["groupParent"].as_str().is_some(),
            "total": 1,
            "status": sync["status"],
            "table": sync["table"],
        })
    }
}

fn tables_view(parent: Option<&Value>, sync: &Value, progress: &Value) -> Vec<Value> {
    if let Some(parent) = parent {
        let current_id = text(sync, "id").unwrap_or_default();
        return parent["members"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|member| {
                let member_progress = &member["progress"];
                json!({
                    "id": member["id"],
                    "table": member["table"],
                    "status": member["status"],
                    "current": text(member, "id") == Some(current_id),
                    "appliedSeq": member["appliedSeq"],
                    "pendingOutput": member["pendingOutput"],
                    "checkpointId": member["checkpointId"],
                    "workerId": member["workerId"],
                    "phase": member_progress["phase"],
                    "incrementalChanges": member["incrementalChanges"],
                    "lagState": member_progress["lag"]["state"],
                    "lastError": member_progress["lastError"],
                    "retirement": member["retirement"],
                })
            })
            .collect();
    }
    vec![json!({
        "id": sync["id"],
        "table": sync["table"],
        "status": sync["status"],
        "current": true,
        "appliedSeq": progress["applied"]["seq"],
        "pendingOutput": progress["checkpoint"]["pendingOutput"].as_bool().unwrap_or(false),
        "checkpointId": progress["checkpoint"]["checkpointId"],
        "workerId": sync["workerId"],
        "phase": progress["phase"],
        "incrementalChanges": progress["incremental"]["changes"],
        "lagState": progress["lag"]["state"],
        "lastError": progress["lastError"],
        "retirement": sync["retirement"],
    })]
}

fn topology_view(sync: Option<&Value>, job: &Value, step: Option<&str>) -> Value {
    let assignments = job.get("assignments").cloned().unwrap_or(json!([]));
    let previous = job.get("previous").cloned().unwrap_or(json!([]));
    let rejected = job.get("rejected").cloned().unwrap_or(json!([]));
    let actual_workers = assignment_workers(job, "assignments");
    let previous_workers = assignment_workers(job, "previous");
    let planned = json!({
        "pool": job.get("pool").cloned().unwrap_or(Value::Null),
        "placement": job.get("placement").cloned().unwrap_or(Value::Null),
        "perUnit": job.get("perUnit").cloned().unwrap_or(Value::Null),
        "priority": job.get("priority").cloned().unwrap_or(Value::Null),
        "effectivePriority": job.get("effectivePriority").cloned().unwrap_or(Value::Null),
        "algorithm": job.get("algorithm").cloned().unwrap_or(Value::Null),
        "timeoutMs": job.get("timeoutMs").cloned().unwrap_or(Value::Null),
    });
    let actual = json!({
        "assignments": assignments,
        "workers": actual_workers,
        "previous": previous,
        "previousWorkers": previous_workers,
        "rejected": rejected,
        "attemptedWorkers": {
            "current": actual_workers,
            "previous": previous_workers,
        },
    });
    let step_text = step.unwrap_or("");
    let source_plugin = sync
        .and_then(|value| value.get("source"))
        .and_then(|value| value.get("plugin"))
        .cloned()
        .unwrap_or_else(|| json!(job.get("plugin").cloned().unwrap_or(Value::Null)));
    let target_plugin = sync
        .and_then(|value| value.get("target"))
        .and_then(|value| value.get("plugin"))
        .cloned()
        .unwrap_or(Value::Null);
    let source_actual = if step_text.starts_with("src") {
        json!(actual_workers)
    } else {
        json!([])
    };
    let target_actual = if step_text.starts_with("sink") {
        json!(actual_workers)
    } else {
        json!([])
    };
    let table = sync
        .map(|value| value["table"].clone())
        .unwrap_or(Value::Null);
    let nodes = if sync.is_some() {
        json!([
            {
                "role": "source",
                "label": "源",
                "plugin": source_plugin,
                "table": table,
                "executedHere": step_text.starts_with("src"),
                "actualWorkers": source_actual,
            },
            {
                "role": "target",
                "label": "目标",
                "plugin": target_plugin,
                "table": table,
                "executedHere": step_text.starts_with("sink"),
                "actualWorkers": target_actual,
            }
        ])
    } else {
        json!([{
            "role": "job",
            "label": "Worker 执行",
            "plugin": job.get("plugin").cloned().unwrap_or(Value::Null),
            "executedHere": true,
            "actualWorkers": actual_workers,
        }])
    };
    json!({
        "nodes": nodes,
        "table": table,
        "method": if sync.is_some() { "managed_sync_steps" } else { "plugin_job" },
        "planned": planned,
        "actual": actual,
    })
}

fn service_summary(sync: &Value, progress: &Value) -> Value {
    json!({
        "id": sync["id"],
        "name": sync["name"],
        "revision": sync["revision"],
        "table": sync["table"],
        "mode": sync["mode"],
        "status": sync["status"],
        "retirement": sync["retirement"],
        "groupParent": sync["groupParent"],
        "isGroupMember": sync["groupParent"].as_str().is_some(),
        "generation": progress["generation"],
        "attempt": progress["attempt"],
        "activeJobId": progress["activeJobId"],
        "activeStep": progress["activeStep"],
        "phase": progress["phase"],
        "checkpointId": progress["checkpoint"]["checkpointId"],
        "pendingOutput": progress["checkpoint"]["pendingOutput"].as_bool().unwrap_or(false),
        "lastErrorCode": progress["lastError"]["code"],
        "lastErrorJobId": progress["lastError"]["jobId"],
        "appliedSeq": progress["applied"]["seq"],
        "lastCommitAtMs": progress["applied"]["lastCommitAtMs"],
        "workerId": sync["workerId"],
        "scopeDigest": sync["scopeDigest"],
        "hasLifecycle": !sync["lifecycle"].is_null(),
    })
}

fn build_attempts(
    runtime: &Runtime,
    history: &[Value],
    sync_id: Option<&str>,
    sync: Option<&Value>,
    current: Option<&str>,
    job: &Value,
    submitted_at_ms: Option<u64>,
) -> (Vec<Value>, usize) {
    let Some(sync) = sync else {
        let item = job_attempt_view(job, None, None, None, None, submitted_at_ms);
        return (vec![item], 1);
    };
    let progress = &sync["progress"];
    let generation = progress["generation"].as_u64();
    let attempt = progress["attempt"].as_u64();
    let mut order: Vec<(String, Option<u64>)> = Vec::new();
    let mut seen: BTreeSet<String> = BTreeSet::new();
    for entry in history {
        if let Some(job_id) = text(entry, "jobId")
            && seen.insert(job_id.to_owned())
        {
            order.push((job_id.to_owned(), entry["atMs"].as_u64()));
        }
    }
    if let Some(active) = text(progress, "activeJobId")
        && seen.insert(active.to_owned())
    {
        order.push((active.to_owned(), None));
    }
    if let Some(last) = progress["lastError"]["jobId"].as_str()
        && seen.insert(last.to_owned())
    {
        order.push((last.to_owned(), progress["lastError"]["atMs"].as_u64()));
    }
    let total = order.len();
    order.reverse();
    let mut items = Vec::new();
    for (job_id, at_ms) in order.into_iter().take(MAX_ATTEMPTS) {
        let event = if job_id == text(job, "job_id").unwrap_or_default() {
            Some(job.clone())
        } else {
            job_status(runtime, &job_id)
        };
        let event = event.unwrap_or_else(
            || json!({"event":"job","job_id":job_id,"state":"Missing","assignments":[]}),
        );
        items.push(job_attempt_view(
            &event, sync_id, current, generation, attempt, at_ms,
        ));
    }
    (items, total)
}

fn timeline_entries(
    history: &[Value],
    job: &Value,
    audit_items: &[Value],
    failure: &Value,
) -> Vec<Value> {
    let mut items: Vec<Value> = Vec::new();
    for entry in history {
        let event = text(entry, "event").unwrap_or("event");
        let severity = if event.contains("fail") {
            "error"
        } else {
            "info"
        };
        items.push(json!({
            "atMs": entry["atMs"],
            "kind": "sync_history",
            "source": "sync",
            "event": event,
            "message": entry["message"],
            "jobId": entry["jobId"],
            "severity": severity,
            "seq": entry["seq"],
        }));
    }
    if let Some(enqueued) = job["enqueuedAtMs"].as_u64() {
        items.push(json!({
            "atMs": enqueued,
            "kind": "job",
            "source": "scheduler",
            "event": "job_enqueued",
            "message": "作业进入调度队列",
            "jobId": job["job_id"],
            "severity": "info",
        }));
    }
    for event in audit_items {
        items.push(json!({
            "atMs": event["timestampMs"],
            "kind": "audit",
            "source": "audit",
            "event": event["operation"],
            "message": event["detail"],
            "jobId": Value::Null,
            "severity": if matches!(text(event, "outcome"), Some("ok" | "replayed" | "dry_run")) { "info" } else { "error" },
            "seq": event["seq"],
            "identity": event["identity"],
            "outcome": event["outcome"],
            "requestId": event["requestId"],
            "resourceType": event["resourceType"],
            "resourceId": event["resourceId"],
        }));
    }
    if failure["failed"] == true
        && failure["atMs"].as_u64().is_some()
        && !items.iter().any(|item| {
            item["atMs"] == failure["atMs"]
                && matches!(text(item, "event"), Some("sync_failed" | "job_failed"))
        })
    {
        items.push(json!({
            "atMs": failure["atMs"],
            "kind": "failure",
            "source": failure["source"],
            "event": "failure_recorded",
            "message": failure["message"],
            "jobId": failure["jobId"],
            "severity": "error",
        }));
    }
    items.sort_by(|left, right| {
        left["atMs"]
            .as_u64()
            .cmp(&right["atMs"].as_u64())
            .then_with(|| left["kind"].as_str().cmp(&right["kind"].as_str()))
    });
    if items.len() > MAX_TIMELINE {
        let overflow = items.len() - MAX_TIMELINE;
        items.drain(0..overflow);
    }
    items
}

fn sync_trace(
    runtime: &Runtime,
    store: &Store,
    caller: &Caller,
    job: &Value,
    sync: &Value,
    parent: Option<&Value>,
) -> Value {
    let sync_id = text(sync, "id").unwrap_or_default();
    let progress = &sync["progress"];
    let history = sync["history"].as_array().cloned().unwrap_or_default();
    let current = current_job_id(sync, &history);
    let job_id = text(job, "job_id").unwrap_or_default();
    let parsed = parse_attempt(sync_id, job_id);
    let step = parsed
        .as_ref()
        .map(|(_, _, step)| step.clone())
        .or_else(|| text(progress, "activeStep").map(str::to_owned));
    let sync_generation = progress["generation"].as_u64();
    let sync_attempt = progress["attempt"].as_u64();
    let submitted_at_ms = history
        .iter()
        .find(|entry| text(entry, "jobId") == Some(job_id))
        .and_then(|entry| entry["atMs"].as_u64());
    let stale = current.as_deref() != Some(job_id)
        || parsed.as_ref().is_some_and(|(g, att, _)| {
            sync_generation.is_some_and(|want| *g != want)
                || sync_attempt.is_some_and(|want| *att != want)
        });
    let (attempts, attempts_total) = build_attempts(
        runtime,
        &history,
        Some(sync_id),
        Some(sync),
        current.as_deref(),
        job,
        submitted_at_ms,
    );
    let checkpoint_enabled = sync["progress"]["checkpoint"].is_object();
    let checkpoint = &progress["checkpoint"];
    let pending_batch = &progress["pending"];
    let pending_output =
        checkpoint_enabled && checkpoint["pendingOutput"].as_bool().unwrap_or(false);
    let pending_state = if !checkpoint_enabled {
        if pending_batch.is_object() {
            "not_checkpointed"
        } else {
            "unsupported"
        }
    } else if pending_output {
        "awaiting_target_confirmation"
    } else if pending_batch.is_object() {
        "batch_in_progress"
    } else {
        "none"
    };
    let pending_view = json!({
        "supported": checkpoint_enabled,
        "pending": pending_output,
        "state": pending_state,
        "checkpoint": if checkpoint_enabled { checkpoint.clone() } else { Value::Null },
        "batch": if pending_output || checkpoint_enabled { pending_batch.clone() } else { Value::Null },
        "note": match pending_state {
            "unsupported" => "当前任务未启用共享检查点（旧版进程插件或尚未启动）；没有持久化的待确认输出。",
            "not_checkpointed" => "当前任务未启用共享检查点，存在未完成批次，但不会记录为“输出待确认”；不提供按原决议重试。",
            "awaiting_target_confirmation" => "原提交决议已持久化但目标结果尚未确认；必须先按原决议重试同一批次，待确认期间禁止校准、排空或移入回收站。",
            "batch_in_progress" => "当前有批次已读取、等待目标提交；这不是待确认输出。",
            _ => "当前没有待确认输出。",
        },
    });
    let checkpoint_view = json!({
        "enabled": checkpoint_enabled,
        "runId": checkpoint["runId"],
        "checkpointId": checkpoint["checkpointId"],
        "planDigest": checkpoint["planDigest"],
        "manifestDigest": checkpoint["manifestDigest"],
        "pendingOutput": pending_output,
        "state": match pending_state {
            "unsupported" | "not_checkpointed" => "not_enabled",
            "awaiting_target_confirmation" => "pending_output",
            _ if checkpoint_enabled && checkpoint["checkpointId"].as_u64().unwrap_or(0) > 0 => "committed",
            _ if checkpoint_enabled => "no_decision",
            _ => "not_enabled",
        },
        "note": if checkpoint_enabled {
            "检查点决议与输出确认由共享检查点目录持久化；旧代次/旧尝试的句柄保持失效。"
        } else {
            "当前任务未启用共享检查点：仅 Rust 原生插件配对并启用共享存储时记录决议与输出确认。"
        },
    });
    let job_state = text(job, "state").unwrap_or_default();
    let job_failed = matches!(job_state, "Failed" | "Cancelled");
    let sync_last_error = &progress["lastError"];
    let mut failure = json!({
        "failed": false,
        "source": Value::Null,
        "isCurrent": !stale,
        "code": Value::Null,
        "path": Value::Null,
        "message": Value::Null,
        "jobId": Value::Null,
        "step": Value::Null,
        "atMs": Value::Null,
        "recovery": "none",
        "recoveryLabel": "无需恢复",
        "retryable": false,
        "note": "",
    });
    if job_failed {
        let error = job.get("error").cloned().unwrap_or(Value::Null);
        let code = error["code"]
            .as_str()
            .or_else(|| sync_last_error["code"].as_str())
            .unwrap_or(if job_state == "Cancelled" {
                "cancelled"
            } else {
                "job_failed"
            });
        let path = error["path"]
            .as_str()
            .or_else(|| sync_last_error["path"].as_str());
        let message = error["message"]
            .as_str()
            .or_else(|| sync_last_error["message"].as_str());
        let is_current_error = sync_last_error["jobId"].as_str() == Some(job_id);
        failure = json!({
            "failed": true,
            "source": "job",
            "isCurrent": !stale,
            "code": code,
            "path": path,
            "message": message,
            "jobId": job_id,
            "step": step,
            "atMs": if is_current_error { sync_last_error["atMs"].clone() } else { Value::Null },
            "recovery": if pending_output {
                "retry"
            } else if checkpoint_enabled || text(sync, "status") == Some("paused") {
                "resume"
            } else {
                "calibrate"
            },
            "recoveryLabel": if pending_output {
                "按原决议重试"
            } else if checkpoint_enabled {
                "修复后重试"
            } else {
                "诊断并校准"
            },
            "retryable": checkpoint_enabled,
            "note": if stale {
                "这是旧尝试的失败记录。当前任务状态与恢复入口请打开同步任务或最新尝试。"
            } else if pending_output {
                "原提交决议已持久化；只允许按原决议重试同一批次，待确认期间不能校准、排空或移入回收站。"
            } else if checkpoint_enabled {
                "修复原因后可按原检查点重试；重试前请核对当前状态，结果未知时不要重复提交。"
            } else {
                "该任务未启用共享检查点；失败后不能按检查点重试，请先诊断并按需校准重建基线。"
            },
        });
    } else if !stale && text(sync, "status") == Some("failed") {
        failure = json!({
            "failed": true,
            "source": "sync",
            "isCurrent": true,
            "code": sync_last_error["code"],
            "path": sync_last_error["path"],
            "message": sync_last_error["message"],
            "jobId": sync_last_error["jobId"],
            "step": sync_last_error["step"],
            "atMs": sync_last_error["atMs"],
            "recovery": if pending_output { "retry" } else if checkpoint_enabled { "resume" } else { "calibrate" },
            "recoveryLabel": if pending_output { "按原决议重试" } else if checkpoint_enabled { "修复后重试" } else { "诊断并校准" },
            "retryable": checkpoint_enabled,
            "note": if pending_output {
                "原提交决议已持久化；只允许按原决议重试同一批次。"
            } else if checkpoint_enabled {
                "修复原因后可按原检查点重试。"
            } else {
                "该任务未启用共享检查点；请先诊断并按需校准。"
            },
        });
    }
    let (operations, audit_items, audit_scanned, audit_truncated) =
        operations_view(store, caller, job_id, Some(sync));
    let timeline = timeline_entries(&history, job, &audit_items, &failure);
    let actions = actions_for(
        job,
        Some(sync),
        parent,
        stale,
        pending_output,
        checkpoint_enabled,
    );
    let group = group_summary(parent, sync);
    let tables = tables_view(parent, sync, progress);
    let topology = topology_view(Some(sync), job, step.as_deref());
    let latency = latency_view(sync, job);
    let service = service_summary(sync, progress);
    let sync_back = format!("#/sync?syncId={sync_id}");
    let current_link = current
        .as_ref()
        .map(|id| format!("#/job?job={id}&back={sync_back}"));
    json!({
        "schema": TRACE_SCHEMA,
        "generatedAtMs": unix_ms(),
        "jobId": job_id,
        "runId": job["run_id"],
        "syncId": sync_id,
        "attempt": {
            "generation": parsed.as_ref().map(|(g, _, _)| *g),
            "attempt": parsed.as_ref().map(|(_, att, _)| *att),
            "step": step,
            "stepLabel": step.as_deref().map(step_label),
            "submittedAtMs": submitted_at_ms,
            "currentJobId": current,
            "current": current.as_deref() == Some(job_id),
            "stale": stale,
            "readOnly": stale,
            "note": if stale {
                "旧代次/旧尝试只读：其句柄已失效，不能从此页执行恢复；请打开当前同步任务或最新尝试。"
            } else {
                "当前尝试；写操作仍须满足同步状态、检查点与权限前提。"
            },
        },
        "sync": service,
        "group": group,
        "topology": topology,
        "tables": tables,
        "latency": latency,
        "checkpoint": checkpoint_view,
        "pendingOutput": pending_view,
        "failure": failure,
        "attempts": attempts,
        "attemptsTotal": attempts_total,
        "timeline": timeline,
        "operations": operations,
        "operationsScanned": audit_scanned,
        "operationsTruncated": audit_truncated,
        "actions": actions,
        "syncAvailable": true,
        "syncUnavailableReason": Value::Null,
        "links": {
            "job": format!("#/job?job={job_id}"),
            "currentAttempt": current_link,
            "sync": format!("#/sync?syncId={sync_id}"),
            "group": text(sync, "groupParent").map(|id| format!("#/sync?syncId={id}")),
            "tables": tables.iter().filter_map(|table| {
                table["id"].as_str().map(|id| json!({"id": id, "table": table["table"], "href": format!("#/sync?syncId={id}")}))
            }).collect::<Vec<_>>(),
        },
    })
}

fn generic_trace(
    store: &Store,
    caller: &Caller,
    job: &Value,
    sync_unavailable: Option<&str>,
) -> Value {
    let job_id = text(job, "job_id").unwrap_or_default();
    let job_state = text(job, "state").unwrap_or_default();
    let job_failed = matches!(job_state, "Failed" | "Cancelled");
    let (operations, audit_items, audit_scanned, audit_truncated) =
        operations_view(store, caller, job_id, None);
    let mut failure = json!({
        "failed": false, "source": Value::Null, "isCurrent": true,
        "code": Value::Null, "path": Value::Null, "message": Value::Null,
        "jobId": Value::Null, "step": Value::Null, "atMs": Value::Null,
        "recovery": "none", "recoveryLabel": "无需恢复", "retryable": false, "note": "",
    });
    if job_failed {
        let error = job.get("error").cloned().unwrap_or(Value::Null);
        failure = json!({
            "failed": true,
            "source": "job",
            "isCurrent": true,
            "code": error["code"].as_str().unwrap_or(if job_state == "Cancelled" { "cancelled" } else { "job_failed" }),
            "path": error["path"],
            "message": error["message"],
            "jobId": job_id,
            "step": job["operation"],
            "atMs": Value::Null,
            "recovery": "none",
            "recoveryLabel": "核对任务状态后重新提交",
            "retryable": false,
            "note": "普通插件作业只有取消语义，不支持逐作业暂停/恢复；请修复原因后重新提交或核对同步任务。",
        });
    }
    let timeline = timeline_entries(&[], job, &audit_items, &failure);
    let actions = actions_for(job, None, None, false, false, false);
    let attempt = job_attempt_view(job, None, None, None, None, job["enqueuedAtMs"].as_u64());
    let workers = assignment_workers(job, "assignments");
    json!({
        "schema": TRACE_SCHEMA,
        "generatedAtMs": unix_ms(),
        "jobId": job_id,
        "runId": job["run_id"],
        "syncId": Value::Null,
        "attempt": {
            "generation": Value::Null,
            "attempt": Value::Null,
            "step": job["operation"],
            "stepLabel": "插件执行",
            "submittedAtMs": job["enqueuedAtMs"],
            "currentJobId": job_id,
            "current": true,
            "stale": false,
            "readOnly": false,
            "note": "普通插件作业；无同步检查点与跨表范围。",
        },
        "sync": Value::Null,
        "group": {"available": false, "isGroupMember": false, "total": 0},
        "topology": topology_view(None, job, text(job, "operation")),
        "tables": [],
        "latency": {
            "state": "unknown",
            "note": "普通插件作业不记录同步延迟分项；缺失项保持 null。",
            "missing": ["sourceCommitAtMs", "sourceBatchFinishedAtMs", "targetConfirmedAtMs", "sourceCommitToBatchMs", "batchToConfirmMs", "sourceToAckMs"],
            "jobWait": {
                "enqueuedAtMs": job["enqueuedAtMs"],
                "waitedMs": if terminal(job_state) { Value::Null } else { job["waitedMs"].clone() },
                "note": "调度器不持久化终态作业的完成时刻。",
            },
        },
        "checkpoint": {"enabled": false, "state": "not_enabled", "pendingOutput": false, "note": "普通插件作业没有托管检查点。"},
        "pendingOutput": {"supported": false, "pending": false, "state": "unsupported", "batch": Value::Null, "checkpoint": Value::Null, "note": "普通插件作业没有托管待确认输出。"},
        "failure": failure,
        "attempts": [attempt],
        "attemptsTotal": 1,
        "timeline": timeline,
        "operations": operations,
        "operationsScanned": audit_scanned,
        "operationsTruncated": audit_truncated,
        "actions": actions,
        "syncAvailable": false,
        "syncUnavailableReason": sync_unavailable,
        "links": {
            "job": format!("#/job?job={job_id}"),
            "currentAttempt": Value::Null,
            "sync": Value::Null,
            "group": Value::Null,
            "tables": [],
            "workers": workers.iter().map(|id| json!({"id": id, "href": format!("#/node?id={id}&tab=tasks&job={job_id}")})).collect::<Vec<_>>(),
        },
    })
}

/// Attach the T05 trace to a job event. Sync internals are loaded only when
/// the caller may read sync tasks; designer/operator audit restrictions and
/// restricted viewers are enforced by the server's existing caller gates.
pub(super) fn attach(
    runtime: &Runtime,
    store: &Store,
    caller: &Caller,
    mut job: Value,
) -> Result<Value, ApiError> {
    let job_id = text(&job, "job_id").unwrap_or_default().to_owned();
    let sync_id = text(&job, "sync_id").map(str::to_owned);
    let mut sync_available = false;
    let mut unavailable_reason: Option<String> = None;
    let mut sync_detail: Option<Value> = None;
    let mut parent: Option<Value> = None;
    if let Some(sync_id) = &sync_id {
        if !caller.can_read("sync") {
            unavailable_reason =
                Some("当前身份无权读取同步任务详情；仅显示调度作业与本人可读的操作记录。".into());
        } else {
            match sync_tasks::detail(runtime, store, sync_id) {
                Ok(detail) => {
                    sync_available = true;
                    if let Some(parent_id) = text(&detail, "groupParent")
                        && parent_id != sync_id
                    {
                        parent = sync_tasks::detail(runtime, store, parent_id).ok();
                    }
                    sync_detail = Some(detail);
                }
                Err(error) if error.code == "resource_not_found" => {
                    unavailable_reason =
                        Some("关联的同步任务不存在或已不可读；作业与调度记录仍保留。".into());
                }
                Err(error) => return Err(error),
            }
        }
    }
    let trace = match (sync_available, sync_detail.as_ref()) {
        (true, Some(sync)) => sync_trace(runtime, store, caller, &job, sync, parent.as_ref()),
        _ => generic_trace(store, caller, &job, unavailable_reason.as_deref()),
    };
    if sync_available && let Some(link) = trace["links"]["currentAttempt"].as_str() {
        let _ = link;
    }
    let _ = job_id;
    job["trace"] = trace;
    Ok(job)
}

fn status_matches(state: &str, wanted: &str) -> bool {
    let state = state.to_ascii_lowercase();
    match wanted {
        "active" => !terminal(state.as_str()),
        "terminal" => terminal(state.as_str()),
        other => state == other,
    }
}

fn scope_ids(lookup: &BTreeMap<String, Value>, value: &str) -> BTreeSet<String> {
    let mut ids = BTreeSet::new();
    if let Some(item) = lookup.get(value) {
        if item["isGroup"] == true {
            ids.insert(value.to_owned());
            for (id, candidate) in lookup {
                if candidate["groupParent"].as_str() == Some(value) {
                    ids.insert(id.clone());
                }
            }
        } else {
            ids.insert(value.to_owned());
        }
    }
    ids
}

fn job_text(job: &Value, lookup: &BTreeMap<String, Value>) -> String {
    let mut parts = vec![
        text(job, "job_id").unwrap_or_default().to_owned(),
        text(job, "run_id").unwrap_or_default().to_owned(),
        text(job, "sync_id").unwrap_or_default().to_owned(),
        job["plugin"]["id"].as_str().unwrap_or_default().to_owned(),
        text(job, "capability").unwrap_or_default().to_owned(),
    ];
    for field in ["assignments", "previous"] {
        parts.extend(assignment_workers(job, field));
    }
    if let Some(sync) = text(job, "sync_id").and_then(|id| lookup.get(id)) {
        parts.push(text(sync, "name").unwrap_or_default().to_owned());
        parts.push(text(sync, "table").unwrap_or_default().to_owned());
        parts.push(text(sync, "groupName").unwrap_or_default().to_owned());
    }
    parts.join(" ").to_ascii_lowercase()
}

fn enrich_job(job: &Value, lookup: &BTreeMap<String, Value>, sync_readable: bool) -> Value {
    let mut item = job.clone();
    let sync_id = text(job, "sync_id");
    let sync = if sync_readable {
        sync_id.and_then(|id| lookup.get(id))
    } else {
        None
    };
    let current = sync.and_then(|value| {
        if let Some(active) = text(value, "activeJobId") {
            Some(active.to_owned())
        } else if text(value, "status") == Some("failed") {
            value["lastErrorJobId"]
                .as_str()
                .or_else(|| value["lastJobId"].as_str())
                .map(str::to_owned)
        } else {
            value["lastJobId"].as_str().map(str::to_owned)
        }
    });
    if let Some(sync) = sync {
        item["sync"] = sync.clone();
        let parsed =
            sync_id.and_then(|id| parse_attempt(id, text(job, "job_id").unwrap_or_default()));
        let current_job = current.as_deref() == text(job, "job_id");
        item["attempt"] = json!({
            "generation": parsed.as_ref().map(|(g, _, _)| *g),
            "attempt": parsed.as_ref().map(|(_, att, _)| *att),
            "step": parsed.as_ref().map(|(_, _, step)| step.clone()),
            "stepLabel": parsed.as_ref().map(|(_, _, step)| step_label(step)),
            "current": current_job,
            "stale": !current_job,
        });
    } else {
        item["sync"] = Value::Null;
        item["attempt"] = Value::Null;
    }
    item
}

/// Bounded server-side job search for the T05 run list. Pagination is by
/// page number; the scan is capped and reports when it cannot prove complete.
pub(super) fn list(
    runtime: &Runtime,
    store: &Store,
    caller: &Caller,
    filter: &BTreeMap<String, String>,
    limit: usize,
) -> Result<Value, ApiError> {
    let lookup =
        sync_tasks::lookup(store).map_err(|_| ApiError::failed("management_store_error"))?;
    let sync_readable = caller.can_read("sync");
    let page = match filter.get("page") {
        Some(value) => match value.parse::<usize>() {
            Ok(page) if (1..=1_000).contains(&page) => page,
            _ => return Err(ApiError::invalid("invalid_page").path("/filter/page")),
        },
        None => 1,
    };
    let status = filter.get("status").map(String::as_str);
    if let Some(status) = status {
        let known = [
            "all",
            "active",
            "terminal",
            "pending",
            "reserving",
            "starting",
            "running",
            "recovering",
            "cancelling",
            "cancelled",
            "completed",
            "failed",
        ];
        if !known.contains(&status) {
            return Err(ApiError::invalid("invalid_filter").path("/filter/status"));
        }
    }
    let scope = filter.get("scope").map(String::as_str).unwrap_or("all");
    if !matches!(scope, "all" | "current" | "history") {
        return Err(ApiError::invalid("invalid_filter").path("/filter/scope"));
    }
    let worker = filter.get("worker").map(String::as_str);
    if let Some(worker) = worker
        && !crate::config::valid_id(worker)
    {
        return Err(ApiError::invalid("invalid_filter").path("/filter/worker"));
    }
    let parse_time = |key: &str| -> Result<Option<u64>, ApiError> {
        match filter.get(key) {
            None => Ok(None),
            Some(value) => value
                .parse::<u64>()
                .map(Some)
                .map_err(|_| ApiError::invalid("invalid_filter").path(format!("/filter/{key}"))),
        }
    };
    let from_ms = parse_time("from")?;
    let to_ms = parse_time("to")?;
    if let (Some(from), Some(to)) = (from_ms, to_ms)
        && from > to
    {
        return Err(ApiError::invalid("invalid_filter").path("/filter/from"));
    }
    let sync_scope: Option<BTreeSet<String>> = match (filter.get("group"), filter.get("sync")) {
        (Some(group), _) => {
            let ids = scope_ids(&lookup, group);
            if ids.is_empty() {
                return Err(ApiError::invalid("invalid_filter").path("/filter/group"));
            }
            Some(ids)
        }
        (None, Some(sync)) => {
            let ids = scope_ids(&lookup, sync);
            if ids.is_empty() {
                return Err(ApiError::invalid("invalid_filter").path("/filter/sync"));
            }
            Some(ids)
        }
        (None, None) => None,
    };
    let query = filter
        .get("q")
        .map(|value| value.trim().to_ascii_lowercase())
        .filter(|value| !value.is_empty());
    if query
        .as_ref()
        .is_some_and(|value| value.chars().count() > 80)
    {
        return Err(ApiError::invalid("invalid_filter").path("/filter/q"));
    }
    let jobs = runtime.list_jobs(MAX_JOB_SCAN, 0).map_err(|reason| {
        if reason == "dispatch_unavailable" {
            ApiError::unavailable("dispatch_unavailable")
        } else {
            ApiError::failed("job_store_error")
        }
    })?;
    let scanned = jobs.len();
    let scan_limited = scanned >= MAX_JOB_SCAN;
    let mut matched: Vec<Value> = Vec::new();
    for job in &jobs {
        let state = text(job, "state").unwrap_or_default();
        if let Some(status) = status
            && status != "all"
            && !status_matches(state, status)
        {
            continue;
        }
        let active = !terminal(state);
        if (scope == "current" && !active) || (scope == "history" && active) {
            continue;
        }
        if let Some(worker) = worker {
            let assigned = ["assignments", "previous"].iter().any(|field| {
                job.get(*field)
                    .and_then(Value::as_array)
                    .is_some_and(|bindings| {
                        bindings
                            .iter()
                            .any(|binding| binding["worker"].as_str() == Some(worker))
                    })
            });
            if !assigned {
                continue;
            }
        }
        if let Some(ids) = &sync_scope {
            let Some(sync_id) = text(job, "sync_id") else {
                continue;
            };
            if !ids.contains(sync_id) {
                continue;
            }
        }
        let enqueued = job["enqueuedAtMs"].as_u64().unwrap_or(0);
        if from_ms.is_some_and(|from| enqueued < from) || to_ms.is_some_and(|to| enqueued > to) {
            continue;
        }
        if let Some(query) = &query
            && !job_text(job, &lookup).contains(query)
        {
            continue;
        }
        matched.push(job.clone());
    }
    matched.sort_by(|left, right| {
        right["enqueuedAtMs"]
            .as_u64()
            .cmp(&left["enqueuedAtMs"].as_u64())
            .then_with(|| text(right, "job_id").cmp(&text(left, "job_id")))
    });
    let total = matched.len();
    let offset = page.saturating_sub(1).saturating_mul(limit);
    let start = offset.min(total);
    let end = offset.saturating_add(limit).min(total);
    let items: Vec<Value> = matched[start..end]
        .iter()
        .map(|job| enrich_job(job, &lookup, sync_readable))
        .collect();
    let has_more = end < total;
    let next = has_more.then(|| (offset + limit).to_string());
    Ok(json!({
        "items": items,
        "page": page,
        "pageSize": limit,
        "total": total,
        "hasMore": has_more,
        "nextCursor": next,
        "scanned": scanned,
        "scanLimited": scan_limited,
        "snapshotAtMs": unix_ms(),
        "syncAvailable": sync_readable,
        "filters": {
            "status": status.unwrap_or("all"),
            "sync": filter.get("sync"),
            "group": filter.get("group"),
            "worker": filter.get("worker"),
            "from": filter.get("from"),
            "to": filter.get("to"),
            "q": filter.get("q"),
        },
        "note": "按入队时间倒序分页；单次请求最多扫描 4096 个作业，达到上限时 scanLimited=true。",
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn managed_job_ids_parse_generation_attempt_and_step() {
        assert_eq!(
            parse_attempt("t05grp.t0", "s-t05grp.t0-1-2-sinkbase"),
            Some((1, 2, "sinkbase".into()))
        );
        assert_eq!(
            parse_attempt("orders-sync", "s-orders-sync-12-7-srcinc"),
            Some((12, 7, "srcinc".into()))
        );
        assert_eq!(parse_attempt("t05grp.t0", "s-other-1-1-srcbase"), None);
        assert_eq!(parse_attempt("t05grp.t0", "s-t05grp.t0-1-1"), None);
        assert_eq!(
            parse_attempt("t05grp.t0", "s-t05grp.t0-g1-a1-srcbase"),
            None
        );
    }

    #[test]
    fn current_attempt_falls_back_to_latest_history_when_paused_or_idle() {
        let history = vec![
            json!({"atMs": 1, "event": "job_submitted", "jobId": "s-a-1-1-srcbase"}),
            json!({"atMs": 2, "event": "job_submitted", "jobId": "s-a-1-2-sinkbase"}),
        ];
        let paused = json!({
            "status": "paused",
            "progress": {"activeJobId": null, "lastError": null}
        });
        assert_eq!(
            current_job_id(&paused, &history).as_deref(),
            Some("s-a-1-2-sinkbase")
        );
        let failed = json!({
            "status": "failed",
            "progress": {"activeJobId": null, "lastError": {"jobId": "s-a-1-1-srcbase"}}
        });
        assert_eq!(
            current_job_id(&failed, &history).as_deref(),
            Some("s-a-1-1-srcbase")
        );
    }

    #[test]
    fn trace_operation_rows_exclude_read_only_api_calls() {
        for operation in [
            "resources.get",
            "resources.list",
            "runs.status",
            "jobs.validate",
            "syncs.diagnose",
            "process.observe",
        ] {
            assert!(read_only_operation(operation), "{operation}");
        }
        for operation in [
            "jobs.cancel",
            "syncs.save",
            "syncs.test",
            "syncs.start",
            "syncs.pause",
            "syncs.resume",
            "syncs.stop",
            "syncs.calibrate",
        ] {
            assert!(!read_only_operation(operation), "{operation}");
        }
    }
}
