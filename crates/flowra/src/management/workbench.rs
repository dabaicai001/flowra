//! Read-only operations workbench and derived alerts. Alerts are computed on
//! demand from real observability data (node directory/host samples, scheduler
//! jobs, sync records, staging usage and audit search). Nothing here is on the
//! job submission or dispatch path, and a failing source only degrades its own
//! section to `available:false`.
use super::server::{ApiError, Caller};
use super::store::{EventQuery, Store};
use super::sync as sync_tasks;
use crate::Role;
use crate::runtime::{Runtime, unix_ms};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

const WINDOW_DEFAULT_MS: u64 = 24 * 60 * 60 * 1000;
const MAX_JOB_SCAN: usize = 4096;
const MAX_SYNC_SCAN: usize = 200;
const MAX_EVENT_ITEMS: usize = 8;
const SLOW_CPU_PERCENT: f64 = 80.0;
const SLOW_MEMORY_RATIO: f64 = 90.0;
const SLOW_DISK_RATIO: f64 = 90.0;
const SLOW_JOB_MS: u64 = 8_000;
const LAG_BACKLOG: u64 = 1;
const LAG_MS: u64 = 30_000;

pub(super) const ALERT_KINDS: &[&str] = &[
    "node_offline",
    "node_slow",
    "node_draining",
    "capacity_pressure",
    "drain_pinned_waiting",
    "job_failed",
    "sync_failed",
    "pending_output",
    "sync_lag",
    "sync_staging_capacity",
];
pub(super) const ALERT_SEVERITIES: &[&str] = &["critical", "warning", "info"];
pub(super) const ALERT_OBJECT_TYPES: &[&str] = &["node", "job", "sync", "cluster"];

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct OverviewInput {
    #[serde(default)]
    from: Option<u64>,
    #[serde(default)]
    to: Option<u64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct AlertsInput {
    #[serde(default)]
    from: Option<u64>,
    #[serde(default)]
    to: Option<u64>,
    #[serde(default)]
    kind: Option<String>,
    #[serde(default)]
    severity: Option<String>,
    #[serde(default)]
    object_type: Option<String>,
    #[serde(default)]
    object_id: Option<String>,
    #[serde(default)]
    page: Option<u64>,
    #[serde(default)]
    limit: Option<u64>,
}

pub(super) struct Window {
    pub from: u64,
    pub to: u64,
    pub defaulted: bool,
}

fn window(from: Option<u64>, to: Option<u64>, now: u64) -> Result<Window, ApiError> {
    let defaulted = from.is_none() && to.is_none();
    let to = to.unwrap_or(now).min(now);
    let from = from.unwrap_or(to.saturating_sub(WINDOW_DEFAULT_MS));
    if from > to {
        return Err(ApiError::invalid("invalid_range").path("/from"));
    }
    Ok(Window {
        from,
        to,
        defaulted,
    })
}

fn window_json(window: &Window) -> Value {
    json!({
        "fromMs": window.from,
        "toMs": window.to,
        "defaulted": window.defaulted,
        "basis": "事件与失败作业按发生/入队时间筛选；当前状态告警（离线、排空、容量等待、同步失败、待确认输出、慢节点）反映当前需要处理的问题，不因时间窗被隐藏。",
    })
}

fn within(window: &Window, value: u64) -> bool {
    value >= window.from && value <= window.to
}

struct Sources {
    jobs: bool,
    sync: bool,
    nodes: bool,
    audit: bool,
    dispatch: bool,
    available_nodes: bool,
}

fn sources(caller: &Caller, runtime: &Runtime) -> Sources {
    let jobs = caller.can_read("job");
    let sync = caller.can_read("sync");
    let nodes = caller.can_read("node");
    let audit = caller.can_read_audit();
    let dispatch = runtime.has_dispatch();
    Sources {
        jobs,
        sync,
        nodes,
        audit,
        dispatch,
        available_nodes: nodes && runtime.control.is_some(),
    }
}

struct Collected {
    alerts: Vec<Value>,
    sources: Value,
    node_facts: Value,
    counts: Value,
    sampling_unavailable: Vec<String>,
    notes: Vec<String>,
}

fn severity_rank(value: &str) -> u8 {
    match value {
        "critical" => 0,
        "warning" => 1,
        _ => 2,
    }
}

fn sort_alerts(alerts: &mut [Value]) {
    alerts.sort_by(|left, right| {
        severity_rank(left["severity"].as_str().unwrap_or("info"))
            .cmp(&severity_rank(right["severity"].as_str().unwrap_or("info")))
            .then_with(|| {
                right["occurredAtMs"]
                    .as_u64()
                    .cmp(&left["occurredAtMs"].as_u64())
            })
            .then_with(|| {
                left["id"]
                    .as_str()
                    .unwrap_or("")
                    .cmp(right["id"].as_str().unwrap_or(""))
            })
    });
}

#[allow(clippy::too_many_arguments)]
fn alert(
    kind: &str,
    severity: &str,
    title: impl Into<String>,
    message: impl Into<String>,
    object_type: &str,
    object_id: &str,
    occurred_at_ms: u64,
    now: u64,
    related: Value,
    evidence: Value,
    action_hint: &str,
    source: &str,
    state: &str,
) -> Value {
    json!({
        "id": format!("{kind}~{object_type}~{object_id}"),
        "kind": kind,
        "severity": severity,
        "title": title.into(),
        "message": message.into(),
        "objectType": object_type,
        "objectId": object_id,
        "related": related,
        "occurredAtMs": occurred_at_ms,
        "observedAtMs": now,
        "evidence": evidence,
        "actionHint": action_hint,
        "source": source,
        "state": state,
    })
}

fn number(value: &Value) -> Option<f64> {
    value.as_f64()
}

fn ratio(used: Option<f64>, total: Option<f64>) -> Option<f64> {
    match (used, total) {
        (Some(used), Some(total)) if total > 0.0 => Some(used / total * 100.0),
        _ => None,
    }
}

fn job_brief(job: &Value) -> Value {
    json!({
        "job_id": job["job_id"],
        "run_id": job["run_id"],
        "state": job["state"],
        "capability": job["capability"],
        "units": job["units"],
        "priority": job["priority"],
        "enqueuedAtMs": job["enqueuedAtMs"],
        "waitedMs": job["waitedMs"],
        "reason": job.get("reason").cloned().unwrap_or(Value::Null),
        "sync_id": job.get("sync_id").cloned().unwrap_or(Value::Null),
        "plugin": job.get("plugin").cloned().unwrap_or(Value::Null),
        "placement": job.get("placement").cloned().unwrap_or(Value::Null),
        "assignments": job.get("assignments").cloned().unwrap_or(json!([])),
        "error": job.get("error").cloned().unwrap_or(Value::Null),
    })
}

fn collect(
    runtime: &Runtime,
    store: &Store,
    caller: &Caller,
    from: u64,
    to: u64,
    now: u64,
) -> Collected {
    let src = sources(caller, runtime);
    let mut alerts: Vec<Value> = Vec::new();
    let mut notes: Vec<String> = Vec::new();
    let mut sampling_unavailable: Vec<String> = Vec::new();

    // ---- jobs (needed for capacity, failure and slow-running alerts) ----
    let mut jobs_ok = false;
    let mut jobs_unavailable: Option<&'static str> = None;
    let mut jobs_list: Vec<Value> = Vec::new();
    let mut running_by_worker: BTreeMap<String, Vec<Value>> = BTreeMap::new();
    if !src.jobs {
        jobs_unavailable = Some("permission_denied");
    } else if !src.dispatch {
        jobs_unavailable = Some("dispatch_unavailable");
    } else {
        match runtime.list_jobs(MAX_JOB_SCAN, 0) {
            Ok(jobs) => {
                jobs_ok = true;
                jobs_list = jobs;
            }
            Err(_) => jobs_unavailable = Some("job_store_error"),
        }
    }
    if jobs_ok {
        for job in &jobs_list {
            let state = job["state"].as_str().unwrap_or_default();
            let job_id = job["job_id"].as_str().unwrap_or_default();
            let run_id = job["run_id"].as_str().unwrap_or_default();
            let enqueued = job["enqueuedAtMs"].as_u64().unwrap_or(0);
            match state {
                "Pending" => {
                    let reason = job["reason"].as_str().unwrap_or_default();
                    let placement = &job["placement"];
                    let required = placement["mode"] == "required";
                    let draining_named: Vec<String> = placement["workerIds"]
                        .as_array()
                        .map(|ids| {
                            ids.iter()
                                .filter_map(Value::as_str)
                                .filter(|worker| {
                                    runtime.control.as_ref().is_some_and(|control| {
                                        control.draining_ids().iter().any(|id| id == worker)
                                    })
                                })
                                .map(str::to_owned)
                                .collect()
                        })
                        .unwrap_or_default();
                    let related = json!({
                        "jobId": job_id, "runId": run_id,
                        "syncId": job.get("sync_id").cloned().unwrap_or(Value::Null),
                        "workerId": draining_named.first(),
                    });
                    if reason == "node_draining" && required && !draining_named.is_empty() {
                        let worker = draining_named.first().cloned().unwrap_or_default();
                        alerts.push(alert(
                            "drain_pinned_waiting",
                            "warning",
                            format!("严格指定节点排空中：作业 {job_id} 等待恢复调度"),
                            format!("作业严格指定 Worker {worker}，该节点正在排空；恢复调度前不会派发到其他节点。"),
                            "job",
                            job_id,
                            enqueued,
                            now,
                            related.clone(),
                            json!({
                                "reason": reason,
                                "waitedMs": job["waitedMs"],
                                "placement": placement,
                                "drainingNodes": draining_named,
                                "enqueuedAtMs": enqueued,
                            }),
                            "在节点维护页点击“恢复调度”，或等待维护窗口结束；不要将严格指定作业改派到未授权节点。",
                            "scheduler",
                            "active",
                        ));
                    } else if matches!(
                        reason,
                        "insufficient_resources"
                            | "no_available_worker"
                            | "pool_unavailable"
                            | "capability_unavailable"
                            | "plugin_unavailable"
                            | "labels_unavailable"
                            | "exchange_peer_unavailable"
                            | "node_draining"
                    ) {
                        alerts.push(alert(
                            "capacity_pressure",
                            "warning",
                            format!("调度等待：作业 {job_id}（{reason}）"),
                            format!("作业正在等待调度（{reason}），已等待 {} ms。", job["waitedMs"].as_u64().unwrap_or(0)),
                            "job",
                            job_id,
                            enqueued,
                            now,
                            related,
                            json!({
                                "reason": reason,
                                "waitedMs": job["waitedMs"],
                                "blocked": job.get("blocked").cloned().unwrap_or(Value::Null),
                                "placement": placement,
                                "units": job["units"],
                                "perUnit": job["perUnit"],
                                "enqueuedAtMs": enqueued,
                            }),
                            if reason == "insufficient_resources" {
                                "检查节点容量/槽位或降低单作业资源需求；容量恢复后调度器会按原优先级与算法自动派发。"
                            } else {
                                "检查在线节点、能力/插件/标签/资源池匹配与排空状态；条件满足后会在下一轮调度按原规则派发。"
                            },
                            "scheduler",
                            "active",
                        ));
                    }
                }
                "Reserving" | "Starting" | "Running" | "Recovering" | "Cancelling" => {
                    if matches!(state, "Running" | "Starting" | "Reserving") {
                        for binding in job["assignments"].as_array().into_iter().flatten() {
                            if let Some(worker) = binding["worker"].as_str() {
                                running_by_worker
                                    .entry(worker.to_owned())
                                    .or_default()
                                    .push(job.clone());
                            }
                        }
                    }
                }
                "Failed" => {
                    // The scheduler persists enqueue time but not a terminal
                    // timestamp, and `waitedMs` is recomputed at read time for
                    // terminal jobs. Filter and timestamp by enqueue time so a
                    // just-failed job never falls outside a range captured
                    // before the alert read.
                    let failed_at = enqueued;
                    if within(
                        &Window {
                            from,
                            to,
                            defaulted: false,
                        },
                        failed_at,
                    ) {
                        let error = &job["error"];
                        let code = error["code"].as_str().unwrap_or("job_failed");
                        alerts.push(alert(
                            "job_failed",
                            "warning",
                            format!("作业失败：{job_id}"),
                            format!("作业以 {code} 失败；可打开作业诊断查看失败步骤、关联同步与恢复入口。"),
                            "job",
                            job_id,
                            failed_at,
                            now,
                            json!({
                                "jobId": job_id, "runId": run_id,
                                "syncId": job.get("sync_id").cloned().unwrap_or(Value::Null),
                                "workerId": job["assignments"].as_array().and_then(|items| items.first()).and_then(|item| item["worker"].as_str()),
                            }),
                            json!({
                                "errorCode": code,
                                "errorMessage": error["message"].as_str().map(|text| text.chars().take(200).collect::<String>()),
                                "capability": job["capability"],
                                "units": job["units"],
                                "waitedMs": job["waitedMs"],
                                "assignments": job["assignments"],
                                "syncId": job.get("sync_id").cloned().unwrap_or(Value::Null),
                                "enqueuedAtMs": enqueued,
                            }),
                            "打开作业详情查看诊断与恢复入口；同步作业从对应同步任务按原决议重试。",
                            "scheduler",
                            "recent",
                        ));
                    }
                }
                _ => {}
            }
        }
    }

    // ---- nodes: heartbeat/lease anomalies, draining, slow signals ----
    let mut node_total = 0u64;
    let mut node_online = 0u64;
    let mut node_offline = 0u64;
    let mut node_draining = 0u64;
    let mut node_slow = 0u64;
    let mut node_items: Vec<Value> = Vec::new();
    let mut slow: BTreeMap<String, (Vec<String>, Vec<Value>)> = BTreeMap::new();
    if src.nodes
        && let Some(control) = runtime.control.as_ref()
    {
        let draining_ids: BTreeSet<String> = control.draining_ids().into_iter().collect();
        let views = control.node_views(now);
        node_total = views.len() as u64;
        for view in &views {
            let id = view.record.id.clone();
            let is_draining = draining_ids.contains(&id);
            if view.online {
                node_online += 1;
            } else {
                node_offline += 1;
            }
            if is_draining {
                node_draining += 1;
            }
            let latest = view.record.samples.iter().last();
            let cpu = latest.and_then(|sample| number(&sample["cpuPercent"]));
            let memory = latest.and_then(|sample| {
                ratio(
                    sample["memoryUsedBytes"].as_f64(),
                    sample["memoryTotalBytes"].as_f64(),
                )
            });
            let disk = latest.and_then(|sample| {
                ratio(
                    sample["diskUsedBytes"].as_f64(),
                    sample["diskTotalBytes"].as_f64(),
                )
            });
            let free = view
                .record
                .execution
                .as_ref()
                .and_then(|exec| exec.get("free"))
                .cloned()
                .unwrap_or(Value::Null);
            let capacity = view
                .record
                .execution
                .as_ref()
                .and_then(|exec| exec.get("capacity"))
                .cloned()
                .unwrap_or(Value::Null);
            if view.online && latest.is_none() {
                sampling_unavailable.push(id.clone());
            }
            let mut strains: Vec<Value> = Vec::new();
            if let Some(cpu) = cpu
                && cpu >= SLOW_CPU_PERCENT
            {
                slow.entry(id.clone()).or_default().0.push("cpu".into());
                slow.entry(id.clone()).or_default().1.push(json!({
                    "metric": "cpuPercent", "value": cpu, "threshold": SLOW_CPU_PERCENT,
                }));
                strains.push(json!({"metric":"cpuPercent","value":cpu}));
            }
            if let Some(memory) = memory
                && memory >= SLOW_MEMORY_RATIO
            {
                slow.entry(id.clone()).or_default().0.push("memory".into());
                slow.entry(id.clone()).or_default().1.push(json!({
                    "metric": "memoryPercent", "value": memory, "threshold": SLOW_MEMORY_RATIO,
                }));
                strains.push(json!({"metric":"memoryPercent","value":memory}));
            }
            if let Some(disk) = disk
                && disk >= SLOW_DISK_RATIO
            {
                slow.entry(id.clone()).or_default().0.push("disk".into());
                slow.entry(id.clone()).or_default().1.push(json!({
                    "metric": "diskPercent", "value": disk, "threshold": SLOW_DISK_RATIO,
                }));
                strains.push(json!({"metric":"diskPercent","value":disk}));
            }
            // A long-running allocation is another real slow-node signal.
            if let Some(jobs) = running_by_worker.get(&id) {
                for job in jobs {
                    let enqueued = job["enqueuedAtMs"].as_u64().unwrap_or(now);
                    let elapsed = now.saturating_sub(enqueued);
                    if elapsed >= SLOW_JOB_MS {
                        let entry = slow.entry(id.clone()).or_default();
                        if !entry.0.iter().any(|item| item == "runningJob") {
                            entry.0.push("runningJob".into());
                        }
                        entry.1.push(json!({
                            "metric": "runningJobMs",
                            "value": elapsed,
                            "threshold": SLOW_JOB_MS,
                            "jobId": job["job_id"],
                            "runId": job["run_id"],
                        }));
                        strains.push(json!({"metric":"runningJobMs","value":elapsed}));
                    }
                }
            }
            // Offline = heartbeat/lease anomaly in the bounded directory.
            if !view.online {
                let since = view
                    .record
                    .last_offline_at_ms
                    .unwrap_or(view.record.last_seen_at_ms);
                alerts.push(alert(
                    "node_offline",
                    "warning",
                    format!("Worker 离线：{id}"),
                    "节点未在租约内续租，已被调度器排除；检查 Worker 进程、网络与证书状态。",
                    "node",
                    &id,
                    since,
                    now,
                    json!({"workerId": id}),
                    json!({
                        "online": false,
                        "lastSeenAtMs": view.record.last_seen_at_ms,
                        "lastHeartbeatAtMs": view.record.last_heartbeat_at_ms,
                        "lastOfflineAtMs": view.record.last_offline_at_ms,
                        "leaseExpiresAtMs": view.record.lease_expires_at_ms,
                        "disconnectCount": view.record.disconnect_count,
                        "lastDisconnectReason": view.record.last_disconnect_reason,
                    }),
                    "打开 Worker 详情查看租约、最后更新、生命周期与事件；确认进程/网络恢复后租约重新建立。",
                    "node_directory",
                    "active",
                ));
            }
            if is_draining {
                let (record, _) = store
                    .maintenance_record(&id)
                    .ok()
                    .flatten()
                    .map_or((None, None), |(value, revision)| (Some(value), revision));
                let since = record
                    .as_ref()
                    .and_then(|value| value["sinceMs"].as_u64())
                    .unwrap_or(now);
                alerts.push(alert(
                    "node_draining",
                    if view.online { "info" } else { "warning" },
                    format!("Worker 排空中：{id}"),
                    "该节点停止接收新分配；已有分配继续运行并安全结束；严格指定该节点的等待作业在恢复调度前不会派发。",
                    "node",
                    &id,
                    since,
                    now,
                    json!({"workerId": id}),
                    json!({
                        "draining": true,
                        "online": view.online,
                        "sinceMs": since,
                        "actor": record.as_ref().and_then(|value| value["actor"].as_str()),
                        "requestId": record.as_ref().and_then(|value| value["requestId"].as_str()),
                        "operationId": record.as_ref().and_then(|value| value["operationId"].as_str()),
                        "reason": record.as_ref().and_then(|value| value["reason"].as_str()),
                        "currentAllocations": running_by_worker.get(&id).map_or(0, Vec::len),
                    }),
                    "在 Worker 详情“维护”页核对影响后点击“恢复调度”；恢复只清除排空约束，不强制迁移运行中的任务。",
                    "node_maintenance",
                    "active",
                ));
            }
            node_items.push(json!({
                "id": id,
                "online": view.online,
                "status": if view.online { "online" } else { "offline" },
                "draining": is_draining,
                "lastSeenAtMs": view.record.last_seen_at_ms,
                "lastHeartbeatAtMs": view.record.last_heartbeat_at_ms,
                "leaseRemainingMs": view.lease_remaining_ms,
                "workerVersion": view.record.worker_version,
                "cpuPercent": cpu,
                "memoryPercent": memory,
                "diskPercent": disk,
                "free": free,
                "capacity": capacity,
                "runningJobs": running_by_worker.get(&id).map_or(0, Vec::len),
                "strains": strains,
            }));
        }
        for (id, (reasons, evidence)) in &slow {
            node_slow += 1;
            alerts.push(alert(
                "node_slow",
                "warning",
                format!("慢节点/高负载：{id}"),
                format!(
                    "节点出现持续高负载或长运行作业信号（{}）；请检查运行中任务与宿主资源。",
                    reasons.join("、")
                ),
                "node",
                id,
                now,
                now,
                json!({
                    "workerId": id,
                    "jobId": evidence.iter().find_map(|item| item["jobId"].as_str()),
                    "runId": evidence.iter().find_map(|item| item["runId"].as_str()),
                }),
                json!({
                    "reasons": reasons,
                    "signals": evidence,
                    "thresholds": {
                        "cpuPercent": SLOW_CPU_PERCENT,
                        "memoryPercent": SLOW_MEMORY_RATIO,
                        "diskPercent": SLOW_DISK_RATIO,
                        "runningJobMs": SLOW_JOB_MS,
                    },
                }),
                "打开 Worker 详情查看资源趋势、宿主采样与当前任务；必要时等待长任务结束、排空节点或在维护窗口内排查。",
                "host_sample_or_scheduler",
                "active",
            ));
        }
    } else if !src.nodes {
        notes.push("当前身份无权限读取 Worker 节点信息。".into());
    } else if runtime.control.is_none() {
        notes.push("当前进程未启用控制面节点目录，无法生成节点告警。".into());
    }

    // ---- syncs: failure, pending output, lag and staging capacity ----
    let mut sync_ok = false;
    let mut sync_unavailable: Option<&'static str> = None;
    if !src.sync {
        sync_unavailable = Some("permission_denied");
    } else {
        match sync_tasks::lookup(store) {
            Ok(lookup) => {
                sync_ok = true;
                let mut records: Vec<&Value> = lookup.values().collect();
                records.sort_by(|left, right| {
                    right["updatedAtMs"]
                        .as_u64()
                        .cmp(&left["updatedAtMs"].as_u64())
                });
                let mut staging_checks = 0;
                for record in records.iter().take(MAX_SYNC_SCAN) {
                    let id = record["id"].as_str().unwrap_or_default();
                    let name = record["name"].as_str().unwrap_or(id);
                    let status = record["status"].as_str().unwrap_or_default();
                    let updated = record["updatedAtMs"].as_u64().unwrap_or(0);
                    let pending_output = record["pendingOutput"] == true;
                    let last_error = record["lastErrorCode"].as_str().unwrap_or_default();
                    let related = json!({
                        "syncId": id,
                        "name": name,
                        "jobId": record.get("activeJobId").or_else(|| record.get("lastErrorJobId")).cloned().unwrap_or(Value::Null),
                        "table": record.get("table").cloned().unwrap_or(Value::Null),
                        "groupParent": record.get("groupParent").cloned().unwrap_or(Value::Null),
                    });
                    let base = json!({
                        "id": id,
                        "name": name,
                        "status": status,
                        "pendingOutput": pending_output,
                        "lastErrorCode": if last_error.is_empty() { Value::Null } else { json!(last_error) },
                        "lag": record["lag"],
                        "updatedAtMs": updated,
                        "isGroup": record["isGroup"],
                        "groupParent": record["groupParent"],
                        "table": record["table"],
                        "activeJobId": record["activeJobId"],
                    });
                    if status == "failed" {
                        alerts.push(alert(
                            "sync_failed",
                            "critical",
                            format!("同步失败：{name}"),
                            if last_error.is_empty() {
                                "同步任务处于失败状态；打开同步详情查看诊断与恢复入口。".into()
                            } else {
                                format!("同步任务失败（{last_error}）；打开同步/作业详情查看表级原因与恢复入口。")
                            },
                            "sync",
                            id,
                            updated,
                            now,
                            related.clone(),
                            json!({
                                "base": base,
                                "group": record["groupName"],
                                "lastErrorJobId": record["lastErrorJobId"],
                                "generation": record["generation"],
                                "attempt": record["attempt"],
                            }),
                            "打开同步详情或失败作业的诊断；待确认输出必须先按原决议重试同一批次，不能校准或排空。",
                            "sync_store",
                            "active",
                        ));
                    }
                    if pending_output {
                        alerts.push(alert(
                            "pending_output",
                            "critical",
                            format!("输出待确认：{name}"),
                            "目标提交决议已持久化但结果尚未确认；只允许按原决议重试同一批次，待确认期间禁止校准、排空或移入回收站。",
                            "sync",
                            id,
                            updated,
                            now,
                            related,
                            json!({
                                "base": base,
                                "checkpointId": record["checkpointId"],
                            }),
                            "打开同步详情/失败作业，按原决议重试同一批次；先核对当前状态，不要盲目重试其他操作。",
                            "sync_store",
                            "active",
                        ));
                    } else if status != "failed" {
                        let backlog = record["lag"]["backlogChanges"].as_u64().unwrap_or(0);
                        let lag_ms = record["lag"]["endToEndLagMs"].as_u64().unwrap_or(0);
                        if backlog >= LAG_BACKLOG || lag_ms >= LAG_MS {
                            alerts.push(alert(
                                "sync_lag",
                                "warning",
                                format!("同步延迟/积压：{name}"),
                                format!("积压 {backlog} 条变更，端到端延迟 {lag_ms} ms；请核对源端增量与目标提交。"),
                                "sync",
                                id,
                                updated,
                                now,
                                json!({"syncId": id, "name": name, "jobId": record["activeJobId"]}),
                                json!({
                                    "status": status,
                                    "backlogChanges": backlog,
                                    "endToEndLagMs": lag_ms,
                                    "lagState": record["lag"]["state"],
                                    "updatedAtMs": updated,
                                    "thresholds": {"backlogChanges": LAG_BACKLOG, "endToEndLagMs": LAG_MS},
                                }),
                                "打开同步详情查看延迟分项、检查点与批次进度；持续积压时核对源端写入和目标确认。",
                                "sync_store",
                                "active",
                            ));
                        }
                    }
                    if staging_checks < 64 && !record["isGroup"].as_bool().unwrap_or(false) {
                        staging_checks += 1;
                        if let Ok(lifecycle) = store.lifecycle(id)
                            && lifecycle["warning"] == true
                        {
                            alerts.push(alert(
                                "sync_staging_capacity",
                                "warning",
                                format!("暂存容量预警：{name}"),
                                "共享暂存接近配额或已被拒写；请核对共用配额的其他消费者并等待/清理已确认批次。",
                                "sync",
                                id,
                                updated,
                                now,
                                json!({"syncId": id, "name": name}),
                                json!({
                                    "staging": lifecycle,
                                    "note": "暂存告警仅在共享存储启用生命周期配额时可用；未配置时不会产生该告警。",
                                }),
                                "打开同步详情查看共享暂存用量与保留批数；不要按时间猜测删除未确认批次。",
                                "shared_staging",
                                "active",
                            ));
                        }
                    }
                }
            }
            Err(_) => sync_unavailable = Some("management_store_error"),
        }
    }
    sort_alerts(&mut alerts);
    let mut counts = json!({"critical": 0u64, "warning": 0u64, "info": 0u64});
    for item in &alerts {
        if let Some(key) = item["severity"].as_str() {
            let current = counts[key].as_u64().unwrap_or(0);
            counts[key] = json!(current + 1);
        }
    }
    let staging_available = sync_ok && store.shared_sync();
    let staging_reason = if staging_available {
        Value::Null
    } else if !sync_ok {
        json!(sync_unavailable)
    } else {
        json!("shared_storage_disabled")
    };
    let sources_value = json!({
        "nodes": {"available": src.available_nodes, "reason": if src.nodes { if runtime.control.is_some() { Value::Null } else { json!("control_unavailable") } } else { json!("permission_denied") }},
        "jobs": {"available": jobs_ok, "reason": jobs_unavailable},
        "syncs": {"available": sync_ok, "reason": sync_unavailable},
        "audit": {"available": src.audit, "reason": if src.audit { Value::Null } else { json!("permission_denied") }},
        "stagingCapacity": {"available": staging_available, "reason": staging_reason},
    });
    let node_facts = json!({
        "available": src.available_nodes,
        "reason": if src.nodes { if runtime.control.is_some() { Value::Null } else { json!("control_unavailable") } } else { json!("permission_denied") },
        "total": node_total,
        "online": node_online,
        "offline": node_offline,
        "draining": node_draining,
        "slow": node_slow,
        "samplingUnavailable": sampling_unavailable,
        "note": "节点来自有界 Worker 目录（含最近离线记录）；慢节点由真实宿主采样阈值或长运行作业持续时间判定，缺失采样时不会伪造 0。",
    });
    Collected {
        alerts,
        sources: sources_value,
        node_facts,
        counts,
        sampling_unavailable,
        notes,
    }
}

fn jobs_section(
    runtime: &Runtime,
    src: &Sources,
    window: &Window,
    now: u64,
) -> (Value, Vec<Value>) {
    let base = json!({
        "pending": {"count": 0u64, "items": []},
        "failed": {"count": 0u64, "items": []},
        "running": {"count": 0u64, "items": []},
        "scanned": 0u64,
        "scanLimited": false,
    });
    if !src.jobs {
        let mut value = base;
        value["available"] = json!(false);
        value["reason"] = json!("permission_denied");
        return (value, vec![]);
    }
    if !src.dispatch {
        let mut value = base;
        value["available"] = json!(false);
        value["reason"] = json!("dispatch_unavailable");
        return (value, vec![]);
    }
    let jobs = match runtime.list_jobs(MAX_JOB_SCAN, 0) {
        Ok(jobs) => jobs,
        Err(_) => {
            let mut value = base;
            value["available"] = json!(false);
            value["reason"] = json!("job_store_error");
            return (value, vec![]);
        }
    };
    let mut pending = Vec::new();
    let mut failed = Vec::new();
    let mut running = Vec::new();
    let mut recent_failed = Vec::new();
    for job in &jobs {
        let state = job["state"].as_str().unwrap_or_default();
        let brief = job_brief(job);
        match state {
            "Pending" => pending.push(brief),
            "Failed" => {
                let enqueued_at = job["enqueuedAtMs"].as_u64().unwrap_or(0);
                if within(window, enqueued_at) {
                    recent_failed.push((enqueued_at, brief));
                }
                failed.push(());
            }
            "Reserving" | "Starting" | "Running" | "Recovering" | "Cancelling" => {
                running.push(brief)
            }
            _ => {}
        }
    }
    recent_failed.sort_by_key(|left| std::cmp::Reverse(left.0));
    let recent_failed_items: Vec<Value> = recent_failed.into_iter().map(|(_, item)| item).collect();
    let failed_in_window = recent_failed_items.len() as u64;
    let failed_total = failed.len() as u64;
    let scanned = jobs.len() as u64;
    let value = json!({
        "available": true,
        "reason": null,
        "pending": {"count": pending.len() as u64, "items": pending.iter().take(6).cloned().collect::<Vec<_>>()},
        "failed": {"count": failed_in_window, "total": failed_total, "items": recent_failed_items.iter().take(6).cloned().collect::<Vec<_>>()},
        "failedTotal": failed_total,
        "running": {"count": running.len() as u64, "items": running.iter().take(6).cloned().collect::<Vec<_>>()},
        "scanned": scanned,
        "scanLimited": scanned >= MAX_JOB_SCAN as u64,
        "snapshotAtMs": now,
        "note": "失败作业按入队时间落在时间窗内统计（调度器不持久化终态完成时刻）；进行中/等待作业反映当前状态。单次最多扫描 4096 条。",
    });
    (value, recent_failed_items)
}

fn event_query<'a>(outcome: Option<&'a str>, window: &Window, limit: usize) -> EventQuery<'a> {
    EventQuery {
        identity: None,
        operation: None,
        outcome,
        resource_type: None,
        resource_id: None,
        request_id: None,
        from_ms: Some(window.from),
        to_ms: Some(window.to),
        page: 1,
        limit,
    }
}

fn events_section(store: &Store, caller: &Caller, window: &Window) -> (Value, Vec<Value>) {
    if !caller.can_read_audit() {
        return (
            json!({
                "available": false,
                "reason": "permission_denied",
                "total": null,
                "errors": null,
                "denied": null,
                "items": [],
                "note": "当前身份无权读取审计事件（管理员与未受限只读身份可读）。",
            }),
            vec![],
        );
    }
    let all = store.search_events(&event_query(None, window, MAX_EVENT_ITEMS));
    let errors = store.search_events(&event_query(Some("error"), window, MAX_EVENT_ITEMS));
    let denied = store.search_events(&event_query(Some("denied"), window, MAX_EVENT_ITEMS));
    let retention = store
        .event_retention()
        .unwrap_or_else(|_| json!({"available": false, "reason": "audit_unavailable"}));
    match (all, errors, denied) {
        (Ok(all), Ok(errors), Ok(denied)) => {
            let mut merged: Vec<Value> = errors
                .items
                .iter()
                .chain(denied.items.iter())
                .cloned()
                .collect();
            merged.sort_by(|left, right| {
                right["seq"]
                    .as_u64()
                    .cmp(&left["seq"].as_u64())
                    .then_with(|| {
                        right["timestampMs"]
                            .as_u64()
                            .cmp(&left["timestampMs"].as_u64())
                    })
            });
            let total = all.total;
            let value = json!({
                "available": true,
                "reason": null,
                "total": total,
                "errors": errors.total,
                "denied": denied.total,
                "items": merged.iter().take(MAX_EVENT_ITEMS).cloned().collect::<Vec<_>>(),
                "retention": retention,
                "scanLimited": all.scan_limited || errors.scan_limited || denied.scan_limited,
                "note": "事件来自管理审计流，按时间窗与结果筛选；完整检索、分页与对象/请求号筛选用 events.search。",
            });
            let items = merged.into_iter().take(MAX_EVENT_ITEMS).collect();
            (value, items)
        }
        _ => (
            json!({
                "available": false,
                "reason": "audit_unavailable",
                "total": null,
                "errors": null,
                "denied": null,
                "items": [],
                "note": "审计存储当前不可读；节点、任务与同步状态仍可查看，提交与派发不依赖该区域。",
            }),
            vec![],
        ),
    }
}

pub(super) fn overview(
    runtime: &Runtime,
    store: &Store,
    caller: &Caller,
    input: &Value,
) -> Result<Value, ApiError> {
    if runtime.role != Role::Coordinator {
        return Err(ApiError::unavailable("coordinator_only").retryable(false));
    }
    let parsed: OverviewInput = serde_json::from_value(input.clone())
        .map_err(|_| ApiError::invalid("invalid_input").path("/"))?;
    let now = unix_ms();
    let window = window(parsed.from, parsed.to, now)?;
    let collected = collect(runtime, store, caller, window.from, window.to, now);
    let src = sources(caller, runtime);
    let (tasks, _) = jobs_section(runtime, &src, &window, now);
    let (events, _) = events_section(store, caller, &window);
    let query = format!("from={}&to={}", window.from, window.to);

    let mut node_items: Vec<String> = collected
        .alerts
        .iter()
        .filter(|item| item["objectType"] == "node" && item["severity"] != "info")
        .filter_map(|item| item["objectId"].as_str().map(str::to_owned))
        .collect();
    node_items.sort();
    node_items.dedup();
    // Per-node active allocation counts come from the same bounded scheduler
    // scan used for alerts; they are never inferred from alert presence.
    let mut running_jobs_by_worker: BTreeMap<String, u64> = BTreeMap::new();
    if src.jobs
        && src.dispatch
        && let Ok(jobs) = runtime.list_jobs(MAX_JOB_SCAN, 0)
    {
        for job in &jobs {
            let state = job["state"].as_str().unwrap_or_default();
            if matches!(
                state,
                "Reserving" | "Starting" | "Running" | "Recovering" | "Cancelling"
            ) {
                for binding in job["assignments"].as_array().into_iter().flatten() {
                    if let Some(worker) = binding["worker"].as_str() {
                        *running_jobs_by_worker.entry(worker.to_owned()).or_default() += 1;
                    }
                }
            }
        }
    }
    let node_watch: Vec<Value> = {
        if src.nodes
            && let Some(control) = runtime.control.as_ref()
        {
            let mut views: Vec<Value> = control
                .node_views(now)
                .into_iter()
                .map(|view| {
                    let id = view.record.id.clone();
                    let latest = view.record.samples.iter().last();
                    let draining = control.draining_ids().iter().any(|item| item == &id);
                    json!({
                        "id": id,
                        "online": view.online,
                        "draining": draining,
                        "lastSeenAtMs": view.record.last_seen_at_ms,
                        "leaseRemainingMs": view.lease_remaining_ms,
                        "cpuPercent": latest.and_then(|sample| number(&sample["cpuPercent"])),
                        "memoryPercent": latest.and_then(|sample| ratio(sample["memoryUsedBytes"].as_f64(), sample["memoryTotalBytes"].as_f64())),
                        "free": view.record.execution.as_ref().and_then(|exec| exec.get("free")).cloned().unwrap_or(Value::Null),
                        "capacity": view.record.execution.as_ref().and_then(|exec| exec.get("capacity")).cloned().unwrap_or(Value::Null),
                        "alerting": node_items.iter().any(|item| item == &id),
                        "runningJobs": running_jobs_by_worker.get(&id).copied().unwrap_or(0),
                    })
                })
                .collect();
            views.sort_by(|left, right| {
                let rank = |item: &Value| {
                    if item["alerting"] == true {
                        0
                    } else if item["draining"] == true {
                        1
                    } else if item["online"] != true {
                        2
                    } else {
                        3
                    }
                };
                rank(left)
                    .cmp(&rank(right))
                    .then_with(|| left["id"].as_str().cmp(&right["id"].as_str()))
            });
            views.into_iter().take(12).collect()
        } else {
            vec![]
        }
    };

    let (sync_problem_items, sync_section): (Vec<Value>, Value) = {
        let sync_source = collected.sources["syncs"].clone();
        if sync_source["available"] != true {
            (
                vec![],
                json!({
                    "available": false,
                    "reason": sync_source["reason"],
                    "total": null,
                    "failed": null,
                    "pendingOutput": null,
                    "items": [],
                }),
            )
        } else {
            match sync_tasks::lookup(store) {
                Ok(lookup) => {
                    let mut items: Vec<Value> = lookup
                        .values()
                        .filter(|record| {
                            record["status"] == "failed"
                                || record["pendingOutput"] == true
                                || record["lag"]["backlogChanges"].as_u64().unwrap_or(0) > 0
                        })
                        .cloned()
                        .collect();
                    items.sort_by(|left, right| {
                        right["updatedAtMs"]
                            .as_u64()
                            .cmp(&left["updatedAtMs"].as_u64())
                    });
                    let failed = lookup
                        .values()
                        .filter(|record| record["status"] == "failed")
                        .count() as u64;
                    let pending = lookup
                        .values()
                        .filter(|record| record["pendingOutput"] == true)
                        .count() as u64;
                    let running = lookup
                        .values()
                        .filter(|record| record["status"] == "running")
                        .count() as u64;
                    let total = lookup.len() as u64;
                    (
                        items.iter().take(8).cloned().collect(),
                        json!({
                            "available": true,
                            "reason": null,
                            "total": total,
                            "failed": failed,
                            "pendingOutput": pending,
                            "running": running,
                            "items": items.iter().take(8).cloned().collect::<Vec<_>>(),
                            "note": "同步状态来自持久同步记录（不含连接凭证）；待确认输出优先按原决议重试。",
                        }),
                    )
                }
                Err(_) => (
                    vec![],
                    json!({"available": false, "reason": "management_store_error", "total": null, "failed": null, "pendingOutput": null, "items": []}),
                ),
            }
        }
    };
    let _ = sync_problem_items;

    let alert_items: Vec<Value> = collected.alerts.iter().take(8).cloned().collect();
    let attention_total = collected.alerts.len();
    let ok = json!({
        "schema": "flowra.workbench@1",
        "generatedAtMs": now,
        "window": window_json(&window),
        "permissions": {
            "audit": src.audit,
            "jobs": src.jobs,
            "sync": src.sync,
            "nodes": src.nodes,
            "maintenance": caller.role.permits_write("nodes.drain"),
            "role": caller.role.as_str(),
        },
        "attention": {
            "total": attention_total,
            "critical": collected.counts["critical"],
            "warning": collected.counts["warning"],
            "info": collected.counts["info"],
            "items": alert_items.clone(),
            "truncated": collected.alerts.len() > alert_items.len(),
            "note": "按严重度与发生时间排序；点击进入告警详情、对象或保留时间窗的事件检索。",
        },
        "alerts": {
            "available": !collected.alerts.is_empty() || collected.sources["nodes"]["available"] == true || collected.sources["jobs"]["available"] == true || collected.sources["syncs"]["available"] == true,
            "reason": null,
            "total": attention_total,
            "critical": collected.counts["critical"],
            "warning": collected.counts["warning"],
            "info": collected.counts["info"],
            "items": alert_items,
            "sources": collected.sources.clone(),
        },
        "tasks": tasks,
        "nodes": {
            "summary": collected.node_facts,
            "items": node_watch,
            "note": "最多列出 12 个节点，需处理节点优先；完整 Worker 列表与详情见 #/nodes 与 #/node。",
        },
        "syncs": sync_section,
        "events": events,
        "links": {
            "alerts": format!("#/alerts?{query}"),
            "events": format!("#/events?{query}"),
            "queue": "#/job?status=pending",
            "nodes": "#/nodes",
            "refresh": format!("#/home?{query}"),
        },
        "notes": collected.notes,
        "note": "只读投影；告警在读取时由真实节点目录/宿主采样、调度作业、同步记录、共享暂存与审计计算，不写入调度或业务状态；告警/工作台故障不影响作业提交与派发。",
    });
    Ok(ok)
}

pub(super) fn alerts(
    runtime: &Runtime,
    store: &Store,
    caller: &Caller,
    input: &Value,
) -> Result<Value, ApiError> {
    if runtime.role != Role::Coordinator {
        return Err(ApiError::unavailable("coordinator_only").retryable(false));
    }
    let parsed: AlertsInput = serde_json::from_value(input.clone())
        .map_err(|_| ApiError::invalid("invalid_input").path("/"))?;
    if let Some(kind) = &parsed.kind
        && !ALERT_KINDS.contains(&kind.as_str())
    {
        return Err(ApiError::invalid("invalid_filter").path("/kind"));
    }
    if let Some(severity) = &parsed.severity
        && !ALERT_SEVERITIES.contains(&severity.as_str())
    {
        return Err(ApiError::invalid("invalid_filter").path("/severity"));
    }
    if let Some(object_type) = &parsed.object_type
        && !ALERT_OBJECT_TYPES.contains(&object_type.as_str())
    {
        return Err(ApiError::invalid("invalid_filter").path("/objectType"));
    }
    if let Some(object_id) = &parsed.object_id
        && (object_id.is_empty() || object_id.len() > 128)
    {
        return Err(ApiError::invalid("invalid_filter").path("/objectId"));
    }
    let page = parsed.page.unwrap_or(1);
    if !(1..=1000).contains(&page) {
        return Err(ApiError::invalid("invalid_page").path("/page"));
    }
    let limit = parsed.limit.unwrap_or(20);
    if !(1..=100).contains(&limit) {
        return Err(ApiError::invalid("invalid_limit").path("/limit"));
    }
    let now = unix_ms();
    let window = window(parsed.from, parsed.to, now)?;
    let collected = collect(runtime, store, caller, window.from, window.to, now);
    let filtered: Vec<Value> = collected
        .alerts
        .iter()
        .filter(|item| {
            parsed
                .kind
                .as_deref()
                .is_none_or(|kind| item["kind"] == kind)
                && parsed
                    .severity
                    .as_deref()
                    .is_none_or(|severity| item["severity"] == severity)
                && parsed
                    .object_type
                    .as_deref()
                    .is_none_or(|object_type| item["objectType"] == object_type)
                && parsed
                    .object_id
                    .as_deref()
                    .is_none_or(|object_id| item["objectId"] == object_id)
        })
        .cloned()
        .collect();
    let total = filtered.len() as u64;
    let offset = (page - 1).saturating_mul(limit);
    let page_items: Vec<Value> = filtered
        .iter()
        .skip(offset as usize)
        .take(limit as usize)
        .cloned()
        .collect();
    let has_more = offset + (page_items.len() as u64) < total;
    let _ = collected.sampling_unavailable;
    Ok(json!({
        "schema": "flowra.alerts@1",
        "generatedAtMs": now,
        "window": window_json(&window),
        "available": true,
        "reason": null,
        "filters": {
            "kind": parsed.kind,
            "severity": parsed.severity,
            "objectType": parsed.object_type,
            "objectId": parsed.object_id,
        },
        "sources": collected.sources,
        "counts": collected.counts,
        "items": page_items,
        "page": page,
        "pageSize": limit,
        "total": total,
        "hasMore": has_more,
        "nextCursor": has_more.then(|| (page + 1).to_string()),
        "notes": collected.notes,
        "note": "告警为读取时从真实数据推导的当前/近期异常，不做持久化告警状态；状态类告警不因时间窗隐藏，失败作业按时间窗筛选。",
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn window_defaults_to_recent_day_and_rejects_reversed_ranges() {
        let now = 10 * WINDOW_DEFAULT_MS;
        let default = window(None, None, now).unwrap();
        assert!(default.defaulted);
        assert_eq!(default.to, now);
        assert_eq!(default.from, now - WINDOW_DEFAULT_MS);
        let bounded = window(Some(100), Some(200), now).unwrap();
        assert!(!bounded.defaulted);
        assert_eq!((bounded.from, bounded.to), (100, 200));
        // A future `to` is clamped to now; from=0 means unbounded history.
        let clamped = window(Some(0), Some(now + 500), now).unwrap();
        assert_eq!(clamped.to, now);
        assert_eq!(clamped.from, 0);
        assert_eq!(
            window(Some(300), Some(200), now).err().unwrap().code,
            "invalid_range"
        );
    }

    #[test]
    fn slow_thresholds_and_ratios_do_not_invent_missing_samples() {
        assert_eq!(ratio(Some(90.0), Some(100.0)), Some(90.0));
        assert_eq!(ratio(None, Some(100.0)), None);
        assert_eq!(ratio(Some(1.0), Some(0.0)), None);
        assert!(ALERT_KINDS.contains(&"node_slow"));
        assert!(ALERT_KINDS.contains(&"pending_output"));
        assert!(ALERT_SEVERITIES.contains(&"critical"));
    }

    #[test]
    fn alert_ids_are_stable_and_time_filters_use_inclusive_bounds() {
        let window = Window {
            from: 100,
            to: 200,
            defaulted: false,
        };
        assert!(within(&window, 100));
        assert!(within(&window, 200));
        assert!(!within(&window, 99));
        assert!(!within(&window, 201));
        let first = alert(
            "node_slow",
            "warning",
            "慢节点",
            "test",
            "node",
            "worker-a",
            150,
            200,
            json!({}),
            json!({}),
            "hint",
            "host_sample_or_scheduler",
            "active",
        );
        assert_eq!(first["id"], "node_slow~node~worker-a");
        assert_eq!(first["severity"], "warning");
    }
}
