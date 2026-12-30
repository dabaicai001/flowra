//! Worker maintenance operations: drain (stop new placements) and resume
//! scheduling. The durable maintenance record is written before the in-memory
//! scheduling constraint is changed; running allocations are never fenced,
//! migrated or cancelled by these operations.
use super::server::{ApiError, Caller};
use super::store::Store;
use crate::runtime::{Runtime, unix_ms};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeSet;

const MAX_REASON_CHARS: usize = 240;
const MAX_PREVIEW_JOBS: usize = 20;
const MAX_HISTORY: usize = 8;
const MAX_JOB_SCAN: usize = 4096;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct NodeInput {
    node_id: String,
    #[serde(default)]
    reason: Option<String>,
}

fn parse_input(input: &Value) -> Result<NodeInput, ApiError> {
    let parsed: NodeInput = serde_json::from_value(input.clone())
        .map_err(|_| ApiError::invalid("invalid_input").path("/"))?;
    if !crate::config::valid_id(&parsed.node_id) {
        return Err(ApiError::invalid("invalid_node_id").path("/nodeId"));
    }
    let reason = parsed.reason.map(|value| value.trim().to_owned());
    if reason.as_ref().is_some_and(|value| {
        value.chars().count() > MAX_REASON_CHARS || value.chars().any(char::is_control)
    }) {
        return Err(ApiError::invalid("invalid_reason").path("/reason"));
    }
    Ok(NodeInput {
        node_id: parsed.node_id,
        reason: reason.filter(|value| !value.is_empty()),
    })
}

fn maintenance_record(store: &Store, id: &str) -> Result<(Option<Value>, Option<u64>), ApiError> {
    store
        .maintenance_record(id)
        .map_err(|_| ApiError::failed("management_store_error"))
        .map(|record| match record {
            Some((value, revision)) => (Some(value), revision),
            None => (None, None),
        })
}

fn draining(record: Option<&Value>) -> bool {
    record.is_some_and(|value| value["state"] == "draining")
}

fn node_brief(runtime: &Runtime, id: &str) -> Result<Value, ApiError> {
    let Some(control) = runtime.control.as_ref() else {
        return Err(ApiError::unavailable("control_unavailable").retryable(false));
    };
    let now = unix_ms();
    let Some(view) = control.node_view(id, now) else {
        return Err(ApiError::failed("resource_not_found").path("/nodeId"));
    };
    Ok(json!({
        "id": id,
        "online": view.online,
        "status": if view.online { "online" } else { "offline" },
        "draining": control.draining_ids().iter().any(|item| item == id),
        "leaseRemainingMs": view.lease_remaining_ms,
        "lastSeenAtMs": view.record.last_seen_at_ms,
        "lastHeartbeatAtMs": view.record.last_heartbeat_at_ms,
    }))
}

fn node_hard_match(resources: Option<&Value>, job: &Value) -> bool {
    let Some(resources) = resources else {
        return false;
    };
    let pool = job["pool"]
        .as_str()
        .unwrap_or(crate::dispatch::DEFAULT_POOL);
    let capability = job["capability"].as_str().unwrap_or_default();
    let capabilities_ok = resources["capabilities"]
        .as_array()
        .is_some_and(|items| items.iter().any(|item| item == capability));
    let labels_ok = job["placement"]["labels"].as_object().is_none_or(|labels| {
        labels.iter().all(|(key, value)| {
            resources["labels"]
                .as_object()
                .and_then(|node_labels| node_labels.get(key))
                == Some(value)
        })
    });
    let plugin_ok = match job.get("plugin").filter(|value| !value.is_null()) {
        None => true,
        Some(plugin) => resources["plugins"].as_array().is_some_and(|items| {
            items.iter().any(|item| {
                item["id"] == plugin["id"]
                    && item["version"] == plugin["version"]
                    && item["digest"] == plugin["digest"]
            })
        }),
    };
    resources["pool"].as_str() == Some(pool) && capabilities_ok && labels_ok && plugin_ok
}

fn placement_allows(id: &str, job: &Value) -> bool {
    let placement = &job["placement"];
    match placement["mode"].as_str().unwrap_or("auto") {
        "required" => placement["workerIds"]
            .as_array()
            .is_some_and(|ids| ids.iter().any(|item| item == id)),
        _ => true,
    }
}

fn capacity_fits(view: &crate::control::NodeView, job: &Value) -> bool {
    let per_unit = &job["perUnit"];
    let free = &view.record.execution.as_ref().map_or(Value::Null, |exec| {
        exec.get("free").cloned().unwrap_or(Value::Null)
    });
    let amount = |key: &str| {
        free.get(key)
            .or_else(|| view.record.resources.as_ref().and_then(|res| res.get(key)))
            .and_then(Value::as_u64)
    };
    ["slots", "cpuMillis", "memoryMiB"].iter().all(|key| {
        match (per_unit.get(*key).and_then(Value::as_u64), amount(key)) {
            (Some(need), Some(have)) => have >= need,
            _ => false,
        }
    })
}

fn job_brief(job: &Value) -> Value {
    json!({
        "jobId": job["job_id"],
        "runId": job["run_id"],
        "state": job["state"],
        "capability": job["capability"],
        "units": job["units"],
        "priority": job["priority"],
        "enqueuedAtMs": job["enqueuedAtMs"],
        "waitedMs": job["waitedMs"],
        "reason": job.get("reason").cloned().unwrap_or(Value::Null),
        "syncId": job.get("sync_id").cloned().unwrap_or(Value::Null),
        "placement": job["placement"],
        "plugin": job.get("plugin").cloned().unwrap_or(Value::Null),
        "perUnit": job["perUnit"],
    })
}

fn impact(runtime: &Runtime, id: &str) -> Result<Value, ApiError> {
    let Some(control) = runtime.control.as_ref() else {
        return Err(ApiError::unavailable("control_unavailable").retryable(false));
    };
    let draining_ids: BTreeSet<String> = control.draining_ids().into_iter().collect();
    let now = unix_ms();
    let views: Vec<crate::control::NodeView> = control
        .node_views(now)
        .into_iter()
        .filter(|view| view.record.id != id)
        .collect();
    let alternatives: Vec<&crate::control::NodeView> = views
        .iter()
        .filter(|view| view.online && !draining_ids.contains(&view.record.id))
        .collect();

    let current = runtime.node_jobs(id, "current", 0, 200).map_err(|reason| {
        if reason == "dispatch_unavailable" {
            ApiError::unavailable("dispatch_unavailable").retryable(false)
        } else {
            ApiError::failed("job_store_error")
        }
    })?;
    let current_items: Vec<Value> = current["items"].as_array().cloned().unwrap_or_default();
    let current_total = current["total"]
        .as_u64()
        .unwrap_or(current_items.len() as u64);
    let jobs = runtime.list_jobs(MAX_JOB_SCAN, 0).map_err(|reason| {
        if reason == "dispatch_unavailable" {
            ApiError::unavailable("dispatch_unavailable").retryable(false)
        } else {
            ApiError::failed("job_store_error")
        }
    })?;

    let mut strict = Vec::new();
    let mut reroutable = Vec::new();
    let mut waiting = Vec::new();
    let mut affected: Vec<String> = current_items
        .iter()
        .filter_map(|job| job["job_id"].as_str().map(str::to_owned))
        .collect();
    let mut relevant_pending = 0u64;
    for job in &jobs {
        if job["state"] != "Pending" {
            continue;
        }
        let job_id = job["job_id"].as_str().unwrap_or_default();
        let required_here = job["placement"]["mode"] == "required"
            && job["placement"]["workerIds"]
                .as_array()
                .is_some_and(|ids| ids.iter().any(|item| item == id));
        // Jobs that cannot use this node at all are unaffected by draining it.
        let hard_here = node_hard_match(views_self(runtime, id).as_ref(), job);
        if !required_here && !hard_here {
            continue;
        }
        relevant_pending += 1;
        let eligible_elsewhere: Vec<&crate::control::NodeView> = alternatives
            .iter()
            .copied()
            .filter(|view| {
                node_hard_match(view.record.resources.as_ref(), job)
                    && placement_allows(&view.record.id, job)
            })
            .collect();
        let runnable_elsewhere = eligible_elsewhere
            .iter()
            .any(|view| capacity_fits(view, job));
        let node = job_brief(job);
        if required_here && eligible_elsewhere.is_empty() {
            strict.push(node);
            affected.push(job_id.to_owned());
        } else if !eligible_elsewhere.is_empty() {
            let mut brief = node;
            brief["runnableElsewhere"] = json!(runnable_elsewhere);
            brief["alternativeWorkers"] = json!(
                eligible_elsewhere
                    .iter()
                    .map(|view| view.record.id.clone())
                    .collect::<Vec<_>>()
            );
            reroutable.push(brief);
            affected.push(job_id.to_owned());
        } else {
            waiting.push(node);
            affected.push(job_id.to_owned());
        }
    }
    affected.sort();
    affected.dedup();
    let out_of_scope: Vec<&crate::control::NodeView> = alternatives
        .iter()
        .copied()
        .filter(|view| !draining_ids.contains(&view.record.id))
        .collect();
    let value = json!({
        "currentAssignments": current_total,
        "currentJobs": current_items.iter().take(MAX_PREVIEW_JOBS).map(job_brief).collect::<Vec<_>>(),
        "currentJobsTruncated": current_items.len() > MAX_PREVIEW_JOBS || current_total > current_items.len() as u64,
        "pendingJobs": relevant_pending,
        "strictPinnedWaiting": strict.iter().take(MAX_PREVIEW_JOBS).cloned().collect::<Vec<_>>(),
        "strictPinnedCount": strict.len(),
        "reroutable": reroutable.iter().take(MAX_PREVIEW_JOBS).cloned().collect::<Vec<_>>(),
        "reroutableCount": reroutable.len(),
        "reroutableNowCount": reroutable.iter().filter(|job| job["runnableElsewhere"] == true).count(),
        "otherWaiting": waiting.iter().take(MAX_PREVIEW_JOBS).cloned().collect::<Vec<_>>(),
        "otherWaitingCount": waiting.len(),
        "affectedJobIds": affected.iter().take(50).cloned().collect::<Vec<_>>(),
        "affectedCount": affected.len(),
        "availableOtherWorkers": out_of_scope.iter().map(|view| json!({
            "id": view.record.id,
            "free": view.record.execution.as_ref().and_then(|exec| exec.get("free")).cloned().unwrap_or(Value::Null),
            "capacity": view.record.execution.as_ref().and_then(|exec| exec.get("capacity")).cloned().unwrap_or(Value::Null),
        })).collect::<Vec<_>>(),
        "note": "当前分配保持原绑定并安全结束（不强制迁移）；严格指定本节点的等待作业在排空期间不会派发；其他等待作业按原调度规则评估替代节点。",
    });
    Ok(value)
}

fn views_self(runtime: &Runtime, id: &str) -> Option<Value> {
    runtime
        .control
        .as_ref()
        .and_then(|control| control.node_view(id, unix_ms()))
        .and_then(|view| view.record.resources)
}

fn effect(action: &str, node: &Value) -> Value {
    match action {
        "drain" => json!({
            "stopsNewDispatches": true,
            "existingAssignments": "keep_running",
            "migratesRunningJobs": false,
            "strictPinned": "wait_until_resume",
            "leases": "unchanged",
            "resume": "clears the drain constraint; pending jobs are re-evaluated by the original scheduling rules",
        }),
        _ => json!({
            "stopsNewDispatches": false,
            "existingAssignments": "unchanged",
            "migratesRunningJobs": false,
            "strictPinned": "dispatch_resumes_by_original_rules",
            "leases": "unchanged",
            "online": node["online"],
        }),
    }
}

pub(super) fn state_view(
    store: &Store,
    caller: &Caller,
    id: &str,
    active_allocations: Value,
) -> Value {
    let (record, _) = maintenance_record(store, id).unwrap_or((None, None));
    let is_draining = draining(record.as_ref());
    let can_maintain = caller.role.permits_write("nodes.drain");
    let record = record.unwrap_or(Value::Null);
    let blocked = |action: &str| -> Option<&'static str> {
        if !can_maintain {
            Some("permission_denied")
        } else if action == "drain" && is_draining {
            Some("already_draining")
        } else if action == "resume" && !is_draining {
            Some("not_draining")
        } else {
            None
        }
    };
    let action = |id: &str, label: &str, reason: Option<&'static str>| {
        json!({
            "id": id,
            "label": label,
            "enabled": reason.is_none(),
            "reason": reason.map(|code| match code {
                "permission_denied" => "需要管理员或运维（operator）角色；当前身份只读。",
                "already_draining" => "该节点已在排空中；不会重复排空。",
                _ => "该节点当前未排空，无需恢复。",
            }),
            "reasonCode": reason,
            "operation": format!("nodes.{id}"),
            "requiresConfirmation": true,
            "dryRun": true,
            "impact": if id == "drain" {
                "停止向该 Worker 派发新分配；已有分配安全结束；严格指定该节点的等待作业在恢复前不派发。"
            } else {
                "按原调度规则重新评估等待作业；不强制迁移运行中的分配。"
            },
        })
    };
    let history: Vec<Value> = record["history"]
        .as_array()
        .map(|items| items.iter().rev().take(MAX_HISTORY).cloned().collect())
        .unwrap_or_default();
    json!({
        "readOnly": !can_maintain,
        "available": can_maintain,
        "reason": if can_maintain { Value::Null } else { json!("permission_denied") },
        "state": if is_draining { "draining" } else { "active" },
        "draining": is_draining,
        "sinceMs": record.get("sinceMs").cloned().unwrap_or(Value::Null),
        "updatedAtMs": record.get("updatedAtMs").cloned().unwrap_or(Value::Null),
        "reasonText": record.get("reason").cloned().unwrap_or(Value::Null),
        "actor": record.get("actor").cloned().unwrap_or(Value::Null),
        "requestId": record.get("requestId").cloned().unwrap_or(Value::Null),
        "operationId": record.get("operationId").cloned().unwrap_or(Value::Null),
        "confirmed": record.get("confirmed").cloned().unwrap_or(Value::Bool(false)),
        "lastOperation": record.get("lastOperation").cloned().unwrap_or(Value::Null),
        "history": history,
        "actions": [
            action("drain", "排空（停止接收新任务）", blocked("drain")),
            action("resume", "恢复调度", blocked("resume")),
        ],
        "activeAllocations": active_allocations,
        "note": "排空会立即停止向该节点派发新任务，已有分配继续运行并安全结束；严格指定该节点的作业在恢复调度前保持等待，不会被迁移到其他节点。恢复只清除排空约束并按原调度规则重新计算等待作业；不会强制迁移运行中的任务。操作需要管理员或运维角色，先预检、再确认，写入操作记录与审计。",
        "origin": "T08 真实维护操作",
    })
}

pub(super) fn preview(
    runtime: &Runtime,
    store: &Store,
    action: &str,
    input: &Value,
) -> Result<Value, ApiError> {
    let parsed = parse_input(input)?;
    let id = parsed.node_id.as_str();
    let node = node_brief(runtime, id)?;
    let (record, _) = maintenance_record(store, id)?;
    let is_draining = draining(record.as_ref());
    if action == "drain" && is_draining {
        return Err(ApiError::conflict("node_already_draining")
            .message("该节点已在排空中；如需重新排空请先恢复调度。"));
    }
    if action == "resume" && !is_draining {
        return Err(
            ApiError::conflict("node_not_draining").message("该节点当前未排空，无需恢复调度。")
        );
    }
    let impact = impact(runtime, id)?;
    let node_online = node["online"] == true;
    let mut warnings = Vec::new();
    if !node_online {
        warnings.push(if action == "drain" {
            "节点当前离线：排空状态会持久保存，待节点重新上线后仍阻止新派发。"
        } else {
            "节点当前离线：恢复会清除排空状态；节点重新上线后按原规则参与调度。"
        });
    }
    if action == "drain" && impact["currentAssignments"].as_u64().unwrap_or(0) > 0 {
        warnings.push("存在当前分配：排空不会取消或迁移它们，作业会在原节点安全结束后才释放槽位。");
    }
    if action == "drain" && impact["strictPinnedCount"].as_u64().unwrap_or(0) > 0 {
        warnings.push("存在严格指定本节点的等待作业：它们不会改派到其他节点，恢复调度前保持等待。");
    }
    if action == "drain"
        && impact["reroutableCount"].as_u64().unwrap_or(0) > 0
        && impact["reroutableNowCount"].as_u64().unwrap_or(0)
            < impact["reroutableCount"].as_u64().unwrap_or(0)
    {
        warnings.push("部分可改派作业的替代节点当前容量不足，会继续等待资源恢复。");
    }
    Ok(json!({
        "dryRun": true,
        "action": action,
        "nodeId": id,
        "node": node,
        "currentState": if is_draining { "draining" } else { "active" },
        "nextState": if action == "drain" { "draining" } else { "active" },
        "reason": parsed.reason,
        "effect": effect(action, &node),
        "impact": impact,
        "warnings": warnings,
        "note": if action == "drain" {
            "确认后立即停止向该节点派发新任务；已有分配安全结束；严格指定该节点的作业保持等待；恢复调度后按原规则重新评估。"
        } else {
            "确认后按原调度规则恢复派发；严格指定该节点的等待作业可重新被选中；不强制迁移运行中的分配。"
        },
    }))
}

pub(super) fn change(
    runtime: &Runtime,
    store: &Store,
    caller: &Caller,
    action: &str,
    input: &Value,
    request_id: &str,
    operation_id: &str,
) -> Result<Value, ApiError> {
    let parsed = parse_input(input)?;
    let id = parsed.node_id.as_str();
    let preview = preview(runtime, store, action, input)?;
    let (record, revision) = maintenance_record(store, id)?;
    let was_draining = draining(record.as_ref());
    if action == "drain" && was_draining {
        return Err(ApiError::conflict("node_already_draining"));
    }
    if action == "resume" && !was_draining {
        return Err(ApiError::conflict("node_not_draining"));
    }
    let now = unix_ms();
    let next_state = if action == "drain" {
        "draining"
    } else {
        "active"
    };
    let previous_state = if was_draining { "draining" } else { "active" };
    let mut history: Vec<Value> = record
        .as_ref()
        .and_then(|value| value["history"].as_array())
        .cloned()
        .unwrap_or_default();
    let entry = json!({
        "action": action,
        "state": next_state,
        "previousState": previous_state,
        "atMs": now,
        "actor": caller.identity,
        "requestId": request_id,
        "operationId": operation_id,
        "reason": parsed.reason,
        "confirmed": true,
        "affectedCount": preview["impact"]["affectedCount"],
        "currentAssignments": preview["impact"]["currentAssignments"],
        "strictPinnedCount": preview["impact"]["strictPinnedCount"],
    });
    history.push(entry.clone());
    if history.len() > MAX_HISTORY {
        let overflow = history.len() - MAX_HISTORY;
        history.drain(0..overflow);
    }
    let saved = json!({
        "id": id,
        "state": next_state,
        "previousState": previous_state,
        "sinceMs": now,
        "updatedAtMs": now,
        "reason": parsed.reason,
        "actor": caller.identity,
        "requestId": request_id,
        "operationId": operation_id,
        "confirmed": true,
        "confirmationRequired": true,
        "lastOperation": entry,
        "history": history,
    });
    let revision = store
        .save_maintenance_record(&saved, revision)
        .map_err(|error| {
            if error == "maintenance_stale_revision" {
                ApiError::conflict("maintenance_stale_revision")
            } else {
                ApiError::failed("management_store_error")
            }
        })?;
    // Apply the in-memory scheduling constraint before waking Workers. The
    // durable record is already committed; a failed scheduler refresh is
    // reported and retried by the next maintenance tick / Worker poll.
    runtime.set_node_draining(id, next_state == "draining");
    let dispatch_refreshed = runtime.refresh_dispatch().is_ok();
    let node = node_brief(runtime, id).unwrap_or_else(|_| json!({"id": id}));
    Ok(json!({
        "action": action,
        "nodeId": id,
        "state": next_state,
        "previousState": previous_state,
        "changed": true,
        "actor": caller.identity,
        "requestId": request_id,
        "operationId": operation_id,
        "atMs": now,
        "confirmed": true,
        "revision": revision,
        "reason": preview["reason"],
        "impact": preview["impact"],
        "effect": preview["effect"],
        "warnings": preview["warnings"],
        "node": node,
        "dispatchRefreshed": dispatch_refreshed,
        "note": if action == "drain" {
            "已排空：停止向该节点派发新任务；已有分配保持原绑定并安全结束；严格指定该节点的等待作业在恢复调度前不会派发。"
        } else {
            "已恢复调度：按原调度规则重新评估等待作业；运行中分配保持不变。"
        },
    }))
}
