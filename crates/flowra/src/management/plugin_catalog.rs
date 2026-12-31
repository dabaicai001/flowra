//! T10 read-only plugin catalog and version-detail projection.
//!
//! Discovery is static: reading this catalog only parses the installed plugin
//! directory metadata, Worker registration snapshots and existing management
//! records. It never starts a plugin process, instantiates a WASM module,
//! imports an artifact for execution or submits a job. The runtime-loaded
//! inventory remains explicitly absent until T12.

use super::server::{ApiError, Caller};
use super::settings::CallerRole;
use super::store::Store;
use crate::plugin::PluginRecord;
use crate::plugin::responsibility::{self, KnownPlugin};
use crate::runtime::{Runtime, plugin_summary, unix_ms};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, BTreeSet};

const MAX_CATALOG_PAGE: usize = 200;
const DEFAULT_CATALOG_PAGE: usize = 50;
const MAX_JOB_REFERENCES: usize = 512;
const MAX_RELATED_ITEMS: usize = 64;
const MAX_PLAN_REFERENCES: usize = 256;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CatalogInput {
    #[serde(default)]
    q: Option<String>,
    #[serde(rename = "type", default)]
    plugin_type: Option<String>,
    #[serde(default)]
    capability: Option<String>,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    family: Option<String>,
    #[serde(default)]
    page: Option<u64>,
    #[serde(default)]
    page_size: Option<u64>,
}

#[derive(Default)]
struct References {
    workers: Vec<Value>,
    offline_workers: Vec<Value>,
    workers_available: bool,
    jobs: Vec<Value>,
    jobs_scanned: usize,
    jobs_truncated: bool,
    jobs_available: bool,
    jobs_reason: Option<&'static str>,
    syncs: Vec<Value>,
    syncs_total: usize,
    syncs_truncated: bool,
    syncs_available: bool,
    connections: Vec<Value>,
    connections_total: usize,
    connections_truncated: bool,
    connections_available: bool,
    plans: Vec<Value>,
    plans_total: usize,
    plans_truncated: bool,
    plans_available: bool,
}

fn plugin_key(id: &str, version: &str) -> String {
    format!("{id}@{version}")
}

fn registered_workers(
    runtime: &Runtime,
    id: &str,
    version: &str,
    digest: Option<&str>,
) -> (bool, Vec<Value>, Vec<Value>) {
    let Some(control) = runtime.control.as_ref() else {
        return (false, Vec::new(), Vec::new());
    };
    if runtime.role != crate::Role::Coordinator {
        return (false, Vec::new(), Vec::new());
    }
    let now = unix_ms();
    let mut online = Vec::new();
    let mut offline = Vec::new();
    for view in control.node_views(now) {
        let record = &view.record;
        let Some(registered) = record
            .resources
            .as_ref()
            .and_then(|resources| resources.get("plugins"))
            .and_then(Value::as_array)
        else {
            continue;
        };
        let matched = registered.iter().find(|plugin| {
            plugin["id"].as_str() == Some(id)
                && plugin["version"].as_str() == Some(version)
                && plugin["digest"]
                    .as_str()
                    .is_some_and(|candidate| digest.is_none_or(|expected| candidate == expected))
        });
        if matched.is_none() {
            continue;
        }
        let runtime = record
            .execution
            .as_ref()
            .and_then(|execution| execution.get("runtime"))
            .filter(|runtime| runtime["available"] == true);
        let runtime_entry = runtime.and_then(|runtime| {
            runtime["artifacts"].as_array().and_then(|items| {
                items.iter().find(|item| {
                    item["id"].as_str() == Some(id)
                        && item["version"].as_str() == Some(version)
                        && item["digest"].as_str().is_some_and(|candidate| {
                            digest.is_none_or(|expected| candidate == expected)
                        })
                })
            })
        });
        let runtime_loaded =
            view.online && runtime_entry.is_some_and(|entry| entry["state"] == "loaded");
        let item = json!({
            "id": record.id,
            "online": view.online,
            "registered": true,
            "digest": digest,
            "lastSeenAtMs": record.last_seen_at_ms,
            "lastHeartbeatAtMs": record.last_heartbeat_at_ms,
            "runtimeLoaded": runtime_loaded,
            "runtimeState": if !view.online {
                "offline"
            } else if runtime_loaded {
                "loaded"
            } else if runtime_entry.is_some() {
                "releasing"
            } else {
                "not_loaded"
            },
            "runtimeJobIds": runtime_entry
                .and_then(|entry| entry["references"].as_array())
                .map(|references| {
                    references
                        .iter()
                        .filter_map(|reference| reference["jobId"].as_str().map(str::to_owned))
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default(),
        });
        if view.online {
            online.push(item);
        } else {
            offline.push(item);
        }
    }
    (true, online, offline)
}

fn scan_jobs(
    runtime: &Runtime,
    caller: &Caller,
    id: &str,
    version: &str,
) -> (bool, Option<&'static str>, usize, bool, Vec<Value>) {
    if !caller.can_read("job") {
        return (false, Some("permission_denied"), 0, false, Vec::new());
    }
    let jobs = match runtime.list_jobs(MAX_JOB_REFERENCES, 0) {
        Ok(jobs) => jobs,
        Err(_) => return (false, Some("job_store_unavailable"), 0, false, Vec::new()),
    };
    let scanned = jobs.len();
    let truncated = scanned >= MAX_JOB_REFERENCES;
    let mut items: Vec<Value> = jobs
        .into_iter()
        .filter(|job| {
            job.pointer("/plugin/id").and_then(Value::as_str) == Some(id)
                && job.pointer("/plugin/version").and_then(Value::as_str) == Some(version)
        })
        .map(|job| {
            let artifact_digest = job
                .pointer("/plugin/digest")
                .and_then(Value::as_str)
                .map(str::to_owned);
            json!({
                "jobId": job.get("job_id").cloned().unwrap_or(Value::Null),
                "runId": job.get("run_id").cloned().unwrap_or(Value::Null),
                "state": job.get("state").cloned().unwrap_or(Value::Null),
                "syncId": job.get("sync_id").cloned().unwrap_or(Value::Null),
                "enqueuedAtMs": job.get("enqueuedAtMs").cloned().unwrap_or(Value::Null),
                "plugin": job.get("plugin").cloned().unwrap_or(Value::Null),
                "digest": artifact_digest,
            })
        })
        .collect();
    items.sort_by(|left, right| {
        right["enqueuedAtMs"]
            .as_u64()
            .cmp(&left["enqueuedAtMs"].as_u64())
    });
    let total = items.len();
    items.truncate(MAX_RELATED_ITEMS);
    let truncated = truncated || total > MAX_RELATED_ITEMS;
    items.truncate(MAX_RELATED_ITEMS);
    (true, None, scanned, truncated, items)
}

fn plugin_matches(value: &Value, id: &str, version: &str) -> bool {
    value.get("id").and_then(Value::as_str) == Some(id)
        && value.get("version").and_then(Value::as_str) == Some(version)
}

fn referenced_side<'a>(value: &'a Value, path: &[&str]) -> Option<&'a Value> {
    let mut current = value;
    for segment in path {
        current = current.get(*segment)?;
    }
    Some(current)
}

fn scan_syncs(
    store: &Store,
    caller: &Caller,
    id: &str,
    version: &str,
) -> (bool, usize, bool, Vec<Value>) {
    if !caller.can_read("sync") {
        return (false, 0, false, Vec::new());
    }
    let Ok(records) = store.sync_records() else {
        return (false, 0, false, Vec::new());
    };
    let mut items = Vec::new();
    for (record, _) in records {
        for side in ["source", "target"] {
            let plugin = referenced_side(&record, &[side, "plugin"]);
            let Some(plugin) = plugin else { continue };
            if !plugin_matches(plugin, id, version) {
                continue;
            }
            items.push(json!({
                "id": record.get("id").cloned().unwrap_or(Value::Null),
                "name": record.get("name").cloned().unwrap_or(Value::Null),
                "side": side,
                "status": record.get("status").cloned().unwrap_or(Value::Null),
                "table": record.get("table").cloned().unwrap_or(Value::Null),
                "groupParent": record.get("groupParent").cloned().unwrap_or(Value::Null),
                "revision": record.get("revision").cloned().unwrap_or(Value::Null),
                "plugin": plugin.clone(),
            }));
        }
    }
    items.sort_by(|left, right| {
        left["id"]
            .as_str()
            .unwrap_or("")
            .cmp(right["id"].as_str().unwrap_or(""))
            .then_with(|| left["side"].as_str().cmp(&right["side"].as_str()))
    });
    let total = items.len();
    let truncated = total > MAX_RELATED_ITEMS;
    items.truncate(MAX_RELATED_ITEMS);
    (true, total, truncated, items)
}

fn scan_connections(
    store: &Store,
    caller: &Caller,
    id: &str,
    version: &str,
) -> (bool, usize, bool, Vec<Value>) {
    if !caller.can_read("connection") {
        return (false, 0, false, Vec::new());
    }
    let Ok(records) = store.connection_records() else {
        return (false, 0, false, Vec::new());
    };
    let mut items: Vec<Value> = records
        .into_iter()
        .filter(|(record, _)| {
            record
                .get("plugin")
                .is_some_and(|plugin| plugin_matches(plugin, id, version))
        })
        .map(|(record, _)| {
            json!({
                "id": record.get("id").cloned().unwrap_or(Value::Null),
                "name": record.get("name").cloned().unwrap_or(Value::Null),
                "side": record.get("side").cloned().unwrap_or(Value::Null),
                "revision": record.get("revision").cloned().unwrap_or(Value::Null),
                "plugin": record.get("plugin").cloned().unwrap_or(Value::Null),
            })
        })
        .collect();
    items.sort_by(|left, right| {
        left["id"]
            .as_str()
            .unwrap_or("")
            .cmp(right["id"].as_str().unwrap_or(""))
    });
    let total = items.len();
    let truncated = total > MAX_RELATED_ITEMS;
    items.truncate(MAX_RELATED_ITEMS);
    (true, total, truncated, items)
}

fn scan_plans(
    store: &Store,
    caller: &Caller,
    id: &str,
    version: &str,
) -> (bool, usize, bool, Vec<Value>) {
    if !caller.can_read("plan") {
        return (false, 0, false, Vec::new());
    }
    let Ok((plans, _)) = store.list_plans(None, MAX_PLAN_REFERENCES, 0) else {
        return (false, 0, false, Vec::new());
    };
    let scanned = plans.len();
    let mut items = Vec::new();
    let mut seen = BTreeSet::new();
    for plan in plans {
        let Some(nodes) = plan.get("nodes").and_then(Value::as_array) else {
            continue;
        };
        let matches: Vec<Value> = nodes
            .iter()
            .filter_map(|node| {
                let plugin = node.get("plugin")?;
                if !plugin_matches(plugin, id, version) {
                    return None;
                }
                Some(json!({
                    "nodeId": node.get("id").cloned().unwrap_or(Value::Null),
                    "digest": plugin.get("digest").cloned().unwrap_or(Value::Null),
                }))
            })
            .collect();
        if matches.is_empty() {
            continue;
        }
        let plan_id = plan.get("planId").cloned().unwrap_or(Value::Null);
        let dedupe = plan_id.as_str().unwrap_or("").to_owned();
        if !dedupe.is_empty() && !seen.insert(dedupe) {
            continue;
        }
        items.push(json!({
            "planId": plan_id,
            "taskId": plan.get("taskId").cloned().unwrap_or(Value::Null),
            "version": plan.get("version").cloned().unwrap_or(Value::Null),
            "digest": plan.get("digest").cloned().unwrap_or(Value::Null),
            "publishedAtMs": plan.get("publishedAtMs").cloned().unwrap_or(Value::Null),
            "publishedBy": plan.get("publishedBy").cloned().unwrap_or(Value::Null),
            "nodes": matches,
        }));
    }
    items.sort_by(|left, right| {
        right["publishedAtMs"]
            .as_u64()
            .cmp(&left["publishedAtMs"].as_u64())
    });
    let total = items.len();
    let truncated = scanned >= MAX_PLAN_REFERENCES || total > MAX_RELATED_ITEMS;
    items.truncate(MAX_RELATED_ITEMS);
    (true, total, truncated, items)
}

fn collect_references(
    runtime: &Runtime,
    store: &Store,
    caller: &Caller,
    id: &str,
    version: &str,
    digest: Option<&str>,
) -> References {
    let (workers_available, online, offline) = registered_workers(runtime, id, version, digest);
    let (jobs_available, jobs_reason, jobs_scanned, jobs_truncated, jobs) =
        scan_jobs(runtime, caller, id, version);
    let (syncs_available, syncs_total, syncs_truncated, syncs) =
        scan_syncs(store, caller, id, version);
    let (connections_available, connections_total, connections_truncated, connections) =
        scan_connections(store, caller, id, version);
    let (plans_available, plans_total, plans_truncated, plans) =
        scan_plans(store, caller, id, version);
    References {
        workers: online,
        offline_workers: offline,
        workers_available,
        jobs,
        jobs_scanned,
        jobs_truncated,
        jobs_available,
        jobs_reason,
        syncs,
        syncs_total,
        syncs_truncated,
        syncs_available,
        connections,
        connections_total,
        connections_truncated,
        connections_available,
        plans,
        plans_total,
        plans_truncated,
        plans_available,
    }
}

/// Bounded reference snapshot used by `plugins.uninstall` to explain why a
/// version is still in use. `truncated` means at least one scan stopped at a
/// bound, so an empty result cannot prove "no references".
pub(crate) fn reference_report(
    runtime: &Runtime,
    store: &Store,
    caller: &Caller,
    id: &str,
    version: &str,
) -> Value {
    let references = collect_references(runtime, store, caller, id, version, None);
    let mut value = references_value(&references);
    value["truncated"] = json!(
        references.jobs_truncated
            || references.syncs_truncated
            || references.connections_truncated
            || references.plans_truncated
    );
    value["counts"] = json!({
        "jobs": references.jobs.len(),
        "syncs": references.syncs_total,
        "connections": references.connections_total,
        "plans": references.plans_total,
    });
    value["note"] = json!(
        "卸载引用检查：调度作业、已发布计划、同步任务、数据连接的有界扫描；任何计数大于 0 即拒绝卸载并列出引用对象。Worker 注册快照不是引用，不阻止卸载（停止注册由 Worker 重载目录完成）。"
    );
    value
}

fn references_value(references: &References) -> Value {
    let worker_ids: Vec<Value> = references
        .workers
        .iter()
        .filter_map(|worker| worker["id"].as_str())
        .map(|id| json!(id))
        .collect();
    let offline_worker_ids: Vec<Value> = references
        .offline_workers
        .iter()
        .filter_map(|worker| worker["id"].as_str())
        .map(|id| json!(id))
        .collect();
    json!({
        "workers": {
            "available": references.workers_available,
            "online": references.workers,
            "offline": references.offline_workers,
            "onlineCount": references.workers.len(),
            "registeredWorkerIds": worker_ids,
            "offlineWorkerIds": offline_worker_ids,
            "note": if references.workers_available {
                "注册快照来自在线/最近离线 Worker 的 resources.plugins；其中 runtimeLoaded/runtimeState/runtimeJobIds 是 T12 运行时清单的实时核对结果，注册本身仍不代表已加载。"
            } else {
                "当前进程不是 Coordinator 或未启用控制连接，无法汇总 Worker 注册快照。"
            },
        },
        "jobs": {
            "available": references.jobs_available,
            "reason": references.jobs_reason,
            "items": references.jobs,
            "count": references.jobs.len(),
            "scanned": references.jobs_scanned,
            "truncated": references.jobs_truncated,
            "note": "最近入队的调度作业中固定引用该 id@version 的有界扫描；每条显示作业记录中的固定摘要。",
        },
        "syncs": {
            "available": references.syncs_available,
            "reason": if references.syncs_available { Value::Null } else { json!("permission_denied") },
            "items": references.syncs,
            "count": references.syncs.len(),
            "total": references.syncs_total,
            "truncated": references.syncs_truncated,
            "note": "同步任务的来源/目标固定插件引用；不返回端点配置或凭证。",
        },
        "connections": {
            "available": references.connections_available,
            "reason": if references.connections_available { Value::Null } else { json!("permission_denied") },
            "items": references.connections,
            "count": references.connections.len(),
            "total": references.connections_total,
            "truncated": references.connections_truncated,
            "note": "可复用数据连接绑定的固定插件引用；不返回连接配置或凭证。",
        },
        "plans": {
            "available": references.plans_available,
            "reason": if references.plans_available { Value::Null } else { json!("permission_denied") },
            "items": references.plans,
            "count": references.plans.len(),
            "total": references.plans_total,
            "truncated": references.plans_truncated,
            "note": "已发布任务版本节点中固定引用该 id@version 的引用；计划摘要与节点摘要均来自持久记录。",
        },
    })
}

fn registered_ids(references: &References) -> Vec<Value> {
    references
        .workers
        .iter()
        .filter_map(|worker| worker["id"].as_str())
        .map(|id| json!(id))
        .collect()
}

/// T12 runtime projection. Reads only the real bounded snapshot carried by
/// Worker heartbeats (`execution.runtime`); catalog/registration records are
/// never treated as loaded code. Offline Workers are reported as unknown, not
/// as zero, and their last snapshot is not counted as currently loaded.
fn runtime_state(runtime: &Runtime, filter: Option<(&str, &str, Option<&str>)>) -> Value {
    let Some(control) = runtime.control.as_ref() else {
        return json!({
            "available": false,
            "state": "runtime_unavailable",
            "owner": "T12",
            "reason": "no_worker_control",
            "note": "Coordinator 未连接 Worker 控制面，无法读取运行时清单；注册目录不是已加载清单。",
        });
    };
    if runtime.role != crate::Role::Coordinator {
        return json!({
            "available": false,
            "state": "coordinator_only",
            "owner": "T12",
            "reason": "coordinator_only",
            "note": "运行时清单由 Coordinator 汇总在线 Worker 的心跳快照查询。",
        });
    }
    let now = unix_ms();
    let views = control.node_views(now);
    if views.is_empty() {
        return json!({
            "available": false,
            "state": "no_workers",
            "owner": "T12",
            "reason": "no_workers",
            "note": "尚无 Worker 注册，暂时没有可核对的运行时清单。",
        });
    }
    let matches = |item: &Value| -> bool {
        let Some((id, version, digest)) = filter else {
            return true;
        };
        item["id"].as_str() == Some(id)
            && item["version"].as_str() == Some(version)
            && digest.is_none_or(|expected| item["digest"].as_str() == Some(expected))
    };
    let mut online_snapshots = 0usize;
    let mut loaded_artifact_count = 0usize;
    let mut releasing_artifact_count = 0usize;
    let mut loaded_worker_count = 0usize;
    let mut active_references = 0u64;
    let mut active_instances = 0u64;
    let mut active_processes = 0u64;
    let mut artifacts: Vec<Value> = Vec::new();
    let mut workers: Vec<Value> = Vec::new();
    let mut releases: Vec<Value> = Vec::new();
    for view in &views {
        let record = &view.record;
        let snapshot = record
            .execution
            .as_ref()
            .and_then(|execution| execution.get("runtime"))
            .filter(|value| value["available"] == true);
        let mut worker_items = 0usize;
        let mut worker_loaded = 0usize;
        let mut worker_releasing = 0usize;
        let mut worker_refs = 0u64;
        let mut worker_instances = 0u64;
        let mut worker_processes = 0u64;
        let mut job_ids: BTreeSet<String> = BTreeSet::new();
        if let Some(snapshot) = snapshot
            && view.online
        {
            online_snapshots += 1;
            for item in snapshot["artifacts"].as_array().into_iter().flatten() {
                if !matches(item) {
                    continue;
                }
                worker_items += 1;
                let mut flat = item.clone();
                flat["workerId"] = json!(record.id);
                flat["workerOnline"] = json!(true);
                if item["state"] == "loaded" {
                    worker_loaded += 1;
                    loaded_artifact_count += 1;
                } else {
                    worker_releasing += 1;
                    releasing_artifact_count += 1;
                }
                let refs = item["referenceCount"].as_u64().unwrap_or(0);
                let instances = item["instances"].as_array().map_or(0, Vec::len) as u64;
                let processes = item["processes"].as_array().map_or(0, Vec::len) as u64;
                worker_refs = worker_refs.saturating_add(refs);
                worker_instances = worker_instances.saturating_add(instances);
                worker_processes = worker_processes.saturating_add(processes);
                for reference in item["references"].as_array().into_iter().flatten() {
                    if let Some(job_id) = reference["jobId"].as_str() {
                        job_ids.insert(job_id.to_owned());
                    }
                }
                for release in snapshot["releases"].as_array().into_iter().flatten() {
                    let release_matches = match filter {
                        Some((id, version, digest)) => {
                            release["artifact"]["id"].as_str() == Some(id)
                                && release["artifact"]["version"].as_str() == Some(version)
                                && digest.is_none_or(|expected| {
                                    release["artifact"]["digest"].as_str() == Some(expected)
                                })
                        }
                        None => true,
                    };
                    if release_matches {
                        let mut release = release.clone();
                        release["workerId"] = json!(record.id);
                        releases.push(release);
                    }
                }
                artifacts.push(flat);
            }
        }
        let loaded = view.online && worker_loaded > 0;
        if loaded {
            loaded_worker_count += 1;
        }
        active_references += worker_refs;
        active_instances += worker_instances;
        active_processes += worker_processes;
        workers.push(json!({
            "id": record.id,
            "online": view.online,
            "loaded": loaded,
            "state": if !view.online {
                "offline"
            } else if !snapshot.is_some() {
                "not_reported"
            } else if loaded {
                "loaded"
            } else if worker_items > 0 {
                "releasing"
            } else {
                "not_loaded"
            },
            "stale": !view.online,
            "loadedArtifacts": worker_loaded,
            "releasingArtifacts": worker_releasing,
            "activeArtifacts": worker_items,
            "activeReferences": worker_refs,
            "activeInstances": worker_instances,
            "activeProcesses": worker_processes,
            "jobIds": job_ids,
            "runtimeAvailable": snapshot.is_some() && view.online,
            "lastHeartbeatAtMs": record.last_heartbeat_at_ms,
        }));
    }
    releases.sort_by(|a, b| {
        b["atMs"]
            .as_u64()
            .unwrap_or(0)
            .cmp(&a["atMs"].as_u64().unwrap_or(0))
    });
    releases.truncate(16);
    let state = if loaded_artifact_count > 0 {
        "loaded"
    } else if releasing_artifact_count > 0 {
        "releasing"
    } else if online_snapshots > 0 {
        "idle"
    } else {
        "offline"
    };
    let note = match state {
        "loaded" => {
            "当前有 Worker 正在运行已加载的插件；仅列出真实任务引用/实例/进程，注册目录不是已加载清单。"
        }
        "releasing" => "最后一个任务引用已释放，条目处于有界释放宽限期；到期后模块/实例归零。",
        "idle" => "在线 Worker 当前没有已加载的插件代码；最近释放记录见 releases。",
        _ => "Worker 当前离线，最后一次快照已过期，不能确认当前驻留；不作为已加载计数。",
    };
    json!({
        "available": online_snapshots > 0,
        "state": state,
        "owner": "T12",
        "generatedAtMs": now,
        "loadedWorkerCount": loaded_worker_count,
        "loadedArtifactCount": loaded_artifact_count,
        "releasingArtifactCount": releasing_artifact_count,
        "activeReferences": active_references,
        "activeInstances": active_instances,
        "activeProcesses": active_processes,
        "artifacts": artifacts,
        "workers": workers,
        "releases": releases,
        "source": "在线 Worker 心跳 execution.runtime（T12 本机运行时注册表）",
        "note": note,
    })
}

fn install_source(record: &PluginRecord) -> Value {
    let (channel, label) = match record.install_kind.as_deref() {
        Some("directory") => (Some("directory"), "本地目录（plugins.install）"),
        Some("archive") => (Some("archive"), "本地 tar 归档（plugins.install）"),
        Some("upload") => (Some("upload"), "浏览器离线导入（分阶段上传 + 预览确认）"),
        _ => (None, "未记录（旧目录条目）"),
    };
    json!({
        "channel": channel,
        "recorded": record.install_kind.is_some(),
        "label": label,
        "pathAvailable": false,
        "installedAtMs": record.installed_at_ms,
        "archiveSha256Scoped": false,
        "note": "目录只持久化安装渠道（本地目录/归档/浏览器离线导入）与产物摘要，不持久化本机来源路径；离线导入的归档摘要见导入确认结果与审计（不入目录记录）。",
    })
}

fn signature_value(record: &PluginRecord) -> Value {
    json!({
        "algorithm": "sha256",
        "digest": record.artifact.digest,
        "digestScope": "可执行产物字节（plugin.wasm / plugin.bin / plugin.py）的 SHA-256；不覆盖清单与表单。",
        "signed": false,
        "signatureAvailable": false,
        "note": "插件目录当前只记录产物摘要，没有独立的生产签名/证书元数据。Worker 原生策略会在宿主侧核验固定摘要，但目录不伪造签名；摘要不是代码签名证明。",
    })
}

fn compatibility_value(record: &PluginRecord) -> Value {
    let execution = responsibility::execution_of(record);
    let requires_native_policy = record.manifest.native_plugin();
    let production_eligible = responsibility::known(&record.artifact.id, &record.artifact.version)
        .map(|known| known.production_eligible)
        .unwrap_or(execution != "python");
    json!({
        "sdkVersion": record.manifest.sdk_version,
        "controlProtocol": crate::control::wire_version(),
        "execution": execution,
        "permissions": record.manifest.permissions,
        "requiresNativePolicy": requires_native_policy,
        "productionEligible": production_eligible,
        "note": match execution {
            "native" => "需 Worker 原生策略授权固定摘要（rust-source-v1 / rust-sink-v1）与对应平台；连接器还需 Worker 私有 profile/共享存储，目录读取不检查授权。",
            "python" => "历史受信 Python 进程，依赖本地解释器与 Worker 授权；生产模式拒绝，不得作为新任务或回退路径。",
            _ => "SDK v1 WASM 沙箱按需执行；无需 Worker 原生策略，不访问文件、网络或凭证。",
        },
        "workerProtocol": "v10 控制面与独立 Worker 调度；注册目录固定版本/摘要。",
    })
}

fn detail_actions(caller: &Caller, record: &PluginRecord, versions: &[PluginRecord]) -> Value {
    let admin = caller.role == CallerRole::Admin;
    let enable_allowed = admin && !record.enabled && !record.uninstalled;
    let disable_allowed = admin && record.enabled;
    let uninstall_allowed = admin && !record.uninstalled;
    let others: Vec<&PluginRecord> = versions
        .iter()
        .filter(|version| {
            version.artifact.version != record.artifact.version && !version.uninstalled
        })
        .collect();
    let switch_allowed = admin && record.enabled && !record.uninstalled && !others.is_empty();
    json!({
        "enable": {
            "allowed": enable_allowed,
            "reason": if enable_allowed { Value::Null } else if !admin { json!("仅管理员可启用插件版本") } else if record.uninstalled { json!("该版本已卸载；重新导入同版同摘要可恢复") } else { json!("该版本已启用") },
            "requiresConfirmation": true,
            "operation": "plugins.enable",
        },
        "disable": {
            "allowed": disable_allowed,
            "reason": if disable_allowed { Value::Null } else if !admin { json!("仅管理员可停用插件版本") } else { json!("该版本已停用") },
            "requiresConfirmation": true,
            "operation": "plugins.disable",
        },
        "switchVersion": {
            "allowed": switch_allowed,
            "reason": if switch_allowed { Value::Null } else if !admin { json!("仅管理员可切换可调度版本") } else if record.uninstalled { json!("该版本已卸载") } else if !record.enabled { json!("先启用一个版本，再在版本之间切换") } else { json!("没有其他已安装版本可切换") },
            "requiresConfirmation": true,
            "operation": "plugins.switch",
            "candidates": others.iter().map(|version| json!({"version": version.artifact.version, "enabled": version.enabled, "digest": version.artifact.digest})).collect::<Vec<_>>(),
            "note": "切换会把目标版本设为可调度并停用同一 id 的其它已启用版本；旧版记录、制品与固定摘要全部保留，已发布任务不改变。升级/回退按版本号方向校验，不静默替换运行中任务。",
        },
        "install": {
            "allowed": admin,
            "reason": if admin { Value::Null } else { json!("仅管理员可导入插件包") },
            "requiresConfirmation": true,
            "operation": "plugins.import.begin",
            "note": "管理员可在插件中心“导入插件包”从浏览器选择未压缩 tar 包，分阶段上传→静态预览→确认后原子登记；不执行插件代码、不联网。既有 CLI/API plugins.install 渠道保持兼容。",
        },
        "uninstall": {
            "allowed": uninstall_allowed,
            "reason": if uninstall_allowed { Value::Null } else if !admin { json!("仅管理员可卸载插件版本") } else { json!("该版本已卸载；历史记录与固定摘要保留") },
            "requiresConfirmation": true,
            "operation": "plugins.uninstall",
            "note": "仅当没有被调度作业、已发布计划、同步任务、数据连接或其它已安装插件依赖时允许；卸载只移出可调度目录，不删除记录、固定摘要或制品对象。",
        },
    })
}

/// Build the enriched detail payload for an installed version.
pub(crate) fn detail(
    runtime: &Runtime,
    store: &Store,
    caller: &Caller,
    record: &PluginRecord,
    revision: u64,
) -> Result<Value, ApiError> {
    let mut value = plugin_summary(record);
    if let Ok(form) = serde_json::to_value(&record.form) {
        value["form"] = form;
    }
    let references = collect_references(
        runtime,
        store,
        caller,
        &record.artifact.id,
        &record.artifact.version,
        Some(&record.artifact.digest),
    );
    let registered = references.workers.len();
    let known = responsibility::known(&record.artifact.id, &record.artifact.version).is_some();
    let all_records: Vec<PluginRecord> = runtime
        .plugin_list()
        .map(|(_, records)| records)
        .unwrap_or_default();
    let all_versions: Vec<PluginRecord> = all_records
        .iter()
        .filter(|item| item.artifact.id == record.artifact.id)
        .cloned()
        .collect();
    let version_rows: Vec<Value> = all_versions
        .iter()
        .map(|item| {
            json!({
                "version": item.artifact.version,
                "digest": item.artifact.digest,
                "enabled": item.enabled,
                "uninstalled": item.uninstalled,
                "uninstalledAtMs": item.uninstalled_at_ms,
                "installedAtMs": item.installed_at_ms,
                "installKind": item.install_kind,
                "current": item.artifact.version == record.artifact.version,
                "schedulable": item.enabled && !item.uninstalled && registered > 0 && item.artifact.version == record.artifact.version,
                "dependencies": item.manifest.dependencies,
            })
        })
        .collect();
    let dependencies = crate::plugin::import::dependency_report(
        &all_records,
        &record.manifest,
        &record.artifact.id,
        &record.artifact.version,
    );
    let dependents: Vec<Value> = all_versions
        .iter()
        .filter(|item| {
            item.artifact.version != record.artifact.version
                && !item.uninstalled
                && item.manifest.dependencies.iter().any(|dependency| {
                    dependency.id == record.artifact.id
                        && dependency.matches(&record.artifact.version)
                })
        })
        .map(|item| {
            json!({
                "id": item.artifact.id,
                "version": item.artifact.version,
                "enabled": item.enabled,
            })
        })
        .collect();
    let mut object = value.as_object().cloned().unwrap_or_default();
    let runtime_projection = runtime_state(
        runtime,
        Some((
            &record.artifact.id,
            &record.artifact.version,
            Some(record.artifact.digest.as_str()),
        )),
    );
    object.insert("revision".into(), json!(revision));
    object.insert("known".into(), json!(known));
    object.insert(
        "status".into(),
        json!({
            "installed": true,
            "enabled": record.enabled && !record.uninstalled,
            "uninstalled": record.uninstalled,
            "uninstalledAtMs": record.uninstalled_at_ms,
            "registered": registered > 0,
            "schedulable": record.enabled && !record.uninstalled && registered > 0,
            "registeredWorkerIds": registered_ids(&references),
            "onlineWorkerCount": registered,
            "offlineWorkerCount": references.offline_workers.len(),
            "runtime": runtime_projection.clone(),
        }),
    );
    object.insert("references".into(), references_value(&references));
    object.insert("signature".into(), signature_value(record));
    object.insert("installSource".into(), install_source(record));
    object.insert("compatibility".into(), compatibility_value(record));
    object.insert(
        "actions".into(),
        detail_actions(caller, record, &all_versions),
    );
    object.insert("versions".into(), json!(version_rows));
    object.insert("dependencies".into(), json!(dependencies));
    object.insert("dependents".into(), json!(dependents));
    object.insert("runtime".into(), runtime_projection.clone());
    object.insert("runtimeBoundary".into(), runtime_projection);
    object.insert(
        "links".into(),
        json!({
            "plugins": "#/plugins",
            "version": format!("#/plugin?id={}&version={}", record.artifact.id, record.artifact.version),
            "jobs": format!("#/plugins?id={}&version={}", record.artifact.id, record.artifact.version),
            "offlineImport": "#/plugin-import",
            "legacyImport": "T11",
            "runtimeLoad": "available",
        }),
    );
    Ok(Value::Object(object))
}

fn status_fields(
    record: Option<&PluginRecord>,
    known: bool,
    references: &References,
    runtime_projection: &Value,
) -> Map<String, Value> {
    let installed = record.is_some();
    let uninstalled = record.is_some_and(|record| record.uninstalled);
    let enabled = record.is_some_and(|record| record.enabled && !record.uninstalled);
    let registered = !references.workers.is_empty();
    let mut fields = Map::new();
    fields.insert("known".into(), json!(known));
    fields.insert("installed".into(), json!(installed));
    fields.insert("uninstalled".into(), json!(uninstalled));
    fields.insert(
        "uninstalledAtMs".into(),
        json!(record.and_then(|record| record.uninstalled_at_ms)),
    );
    fields.insert("enabled".into(), json!(enabled));
    fields.insert("registered".into(), json!(registered));
    fields.insert("schedulable".into(), json!(enabled && registered));
    fields.insert(
        "registeredWorkerIds".into(),
        json!(registered_ids(references)),
    );
    fields.insert(
        "statusLabel".into(),
        json!(if !installed {
            "未安装"
        } else if uninstalled {
            "已卸载 · 历史记录与固定摘要保留"
        } else if !enabled {
            "已停用"
        } else if !registered {
            "已启用 · Worker 尚未注册"
        } else {
            "已启用 · 可调度"
        }),
    );
    fields.insert("runtime".into(), runtime_projection.clone());
    fields
}

fn registered_digest(record: Option<&PluginRecord>, references: &References) -> Option<String> {
    if !references.workers.is_empty() {
        return record.map(|record| record.artifact.digest.clone());
    }
    None
}

fn catalog_entry(
    runtime: &Runtime,
    store: &Store,
    caller: &Caller,
    record: Option<&PluginRecord>,
    known: Option<&KnownPlugin>,
) -> Value {
    let id = record
        .map(|record| record.artifact.id.clone())
        .or_else(|| known.map(|known| known.id.to_owned()))
        .unwrap_or_default();
    let version = record
        .map(|record| record.artifact.version.clone())
        .or_else(|| known.map(|known| known.version.to_owned()))
        .unwrap_or_default();
    let digest = record.map(|record| record.artifact.digest.clone());
    let references = collect_references(runtime, store, caller, &id, &version, digest.as_deref());
    let mut entry = match record {
        Some(record) => {
            let mut summary = plugin_summary(record);
            if let Some(object) = summary.as_object_mut() {
                object.insert("description".into(), json!(record.manifest.description));
            }
            summary
        }
        None => known
            .map(responsibility::known_entry)
            .unwrap_or(Value::Null),
    };
    if let Some(object) = entry.as_object_mut() {
        if let Some(digest) = registered_digest(record, &references) {
            object.insert("registeredDigest".into(), json!(digest));
            object.insert("registeredDigestMatches".into(), json!(true));
        }
        let runtime_projection = runtime_state(runtime, Some((&id, &version, digest.as_deref())));
        for (key, value) in status_fields(record, known.is_some(), &references, &runtime_projection)
        {
            object.insert(key, value);
        }
        object.insert("detailAvailable".into(), json!(record.is_some()));
        object.insert("runtimeBoundary".into(), runtime_projection);
    }
    entry
}

fn catalog_entries(
    runtime: &Runtime,
    store: &Store,
    caller: &Caller,
    records: &[PluginRecord],
) -> Vec<Value> {
    let installed: BTreeMap<(&str, &str), &PluginRecord> = records
        .iter()
        .map(|record| {
            (
                (
                    record.artifact.id.as_str(),
                    record.artifact.version.as_str(),
                ),
                record,
            )
        })
        .collect();
    let mut entries = Vec::new();
    for known in responsibility::KNOWN {
        let record = installed.get(&(known.id, known.version)).copied();
        entries.push(catalog_entry(runtime, store, caller, record, Some(known)));
    }
    for record in records {
        if responsibility::known(&record.artifact.id, &record.artifact.version).is_none() {
            entries.push(catalog_entry(runtime, store, caller, Some(record), None));
        }
    }
    let family_order: BTreeMap<&str, usize> = responsibility::FAMILIES
        .iter()
        .enumerate()
        .map(|(index, family)| (family.id, index))
        .collect();
    entries.sort_by(|left, right| {
        let left_family = left
            .pointer("/family/id")
            .and_then(Value::as_str)
            .unwrap_or("");
        let right_family = right
            .pointer("/family/id")
            .and_then(Value::as_str)
            .unwrap_or("");
        let left_order = family_order.get(left_family).copied().unwrap_or(usize::MAX);
        let right_order = family_order
            .get(right_family)
            .copied()
            .unwrap_or(usize::MAX);
        left_order
            .cmp(&right_order)
            .then_with(|| left_family.cmp(right_family))
            .then_with(|| {
                left["id"]
                    .as_str()
                    .unwrap_or("")
                    .cmp(right["id"].as_str().unwrap_or(""))
            })
            .then_with(|| {
                left["version"]
                    .as_str()
                    .unwrap_or("")
                    .cmp(right["version"].as_str().unwrap_or(""))
            })
    });
    entries
}

fn entry_matches(entry: &Value, input: &CatalogInput, query: Option<&str>) -> bool {
    if let Some(plugin_type) = &input.plugin_type
        && entry["type"].as_str() != Some(plugin_type)
    {
        return false;
    }
    if let Some(capability) = &input.capability
        && entry["capability"].as_str() != Some(capability)
    {
        return false;
    }
    if let Some(family) = &input.family
        && entry.pointer("/family/id").and_then(Value::as_str) != Some(family)
    {
        return false;
    }
    if let Some(status) = &input.status {
        let installed = entry["installed"].as_bool().unwrap_or(false);
        let uninstalled = entry["uninstalled"].as_bool().unwrap_or(false);
        let enabled = entry["enabled"].as_bool().unwrap_or(false);
        let registered = entry["registered"].as_bool().unwrap_or(false);
        let matched = match status.as_str() {
            "all" => true,
            "installed" => installed && !uninstalled,
            "enabled" => enabled,
            "registered" => registered,
            "not_installed" => !installed,
            "disabled" => installed && !enabled && !uninstalled,
            "uninstalled" => installed && uninstalled,
            _ => false,
        };
        if !matched {
            return false;
        }
    }
    if let Some(query) = query {
        let query = query.to_lowercase();
        let mut parts = vec![
            entry["id"].as_str(),
            entry["name"].as_str(),
            entry["type"].as_str(),
            entry["category"].as_str(),
            entry["description"].as_str(),
            entry["capabilityLabel"].as_str(),
            entry["capability"].as_str(),
            entry["eventSemantics"].as_str(),
            entry["boundary"].as_str(),
            entry.pointer("/family/id").and_then(Value::as_str),
            entry.pointer("/family/name").and_then(Value::as_str),
            entry.pointer("/entry/package").and_then(Value::as_str),
        ]
        .into_iter()
        .flatten()
        .map(str::to_owned)
        .collect::<Vec<_>>();
        for field in ["formats", "inputs", "outputs"] {
            if let Some(items) = entry[field].as_array() {
                for item in items {
                    if let Some(text) = item.as_str() {
                        parts.push(text.to_owned());
                    }
                }
            }
        }
        let haystack = parts.join(" ").to_lowercase();
        if !haystack.contains(&query) {
            return false;
        }
    }
    true
}

fn family_catalog(entries: &[Value]) -> (Vec<Value>, Value) {
    let mut grouped: BTreeMap<String, Vec<&Value>> = BTreeMap::new();
    for entry in entries {
        let family_id = entry
            .pointer("/family/id")
            .and_then(Value::as_str)
            .unwrap_or("ext:other")
            .to_owned();
        grouped.entry(family_id).or_default().push(entry);
    }
    let order: BTreeMap<&str, usize> = responsibility::FAMILIES
        .iter()
        .enumerate()
        .map(|(index, family)| (family.id, index))
        .collect();
    let mut families: Vec<(usize, String, Value)> = grouped
        .into_iter()
        .map(|(family_id, items)| {
            let base = responsibility::family_value(&family_id);
            let mut entry_ids = Vec::new();
            let mut capabilities = Vec::new();
            let mut seen_capabilities = BTreeSet::new();
            let mut installed = 0usize;
            let mut enabled = 0usize;
            let mut registered = 0usize;
            for item in &items {
                if let Some(id) = item["id"].as_str() {
                    let version = item["version"].as_str().unwrap_or("");
                    entry_ids.push(json!(plugin_key(id, version)));
                }
                let capability = item["capability"].as_str().unwrap_or("other");
                if seen_capabilities.insert(capability.to_owned()) {
                    let group = responsibility::family(&family_id).and_then(|family| {
                        family
                            .groups
                            .iter()
                            .find(|group| group.capability == capability)
                    });
                    let label = if let Some(spec) = group {
                        spec.label.to_owned()
                    } else {
                        item["capabilityLabel"]
                            .as_str()
                            .unwrap_or(capability)
                            .to_owned()
                    };
                    let description = if let Some(spec) = group {
                        spec.description.to_owned()
                    } else {
                        "当前已安装扩展的声明能力；未登记内置职责含义。".to_owned()
                    };
                    capabilities.push(json!({
                        "capability": capability,
                        "label": label,
                        "description": description,
                        "entryIds": Vec::<String>::new(),
                    }));
                }
                if item["installed"].as_bool().unwrap_or(false) {
                    installed += 1;
                }
                if item["enabled"].as_bool().unwrap_or(false) {
                    enabled += 1;
                }
                if item["registered"].as_bool().unwrap_or(false) {
                    registered += 1;
                }
            }
            let group_order: Vec<&str> = responsibility::family(&family_id)
                .map(|family| family.groups.iter().map(|group| group.capability).collect())
                .unwrap_or_default();
            capabilities.sort_by_key(|capability| {
                let key = capability["capability"].as_str().unwrap_or("");
                group_order
                    .iter()
                    .position(|candidate| *candidate == key)
                    .unwrap_or(usize::MAX)
            });
            let group_capabilities: Vec<Value> = capabilities
                .iter_mut()
                .map(|capability| {
                    let key = capability["capability"].as_str().unwrap_or("");
                    capability["entryIds"] = json!(
                        items
                            .iter()
                            .filter(|item| item["capability"].as_str() == Some(key))
                            .filter_map(|item| {
                                item["id"].as_str().map(|id| {
                                    plugin_key(id, item["version"].as_str().unwrap_or(""))
                                })
                            })
                            .collect::<Vec<_>>()
                    );
                    capability.clone()
                })
                .collect();
            let mut family = base;
            if let Some(object) = family.as_object_mut() {
                object.insert("entryIds".into(), json!(entry_ids));
                object.insert("capabilityGroups".into(), json!(group_capabilities));
                object.insert("itemCount".into(), json!(items.len()));
                object.insert("installedCount".into(), json!(installed));
                object.insert("enabledCount".into(), json!(enabled));
                object.insert("registeredCount".into(), json!(registered));
            }
            let order = order.get(family_id.as_str()).copied().unwrap_or(usize::MAX);
            (order, family_id, family)
        })
        .collect();
    families.sort_by(|left, right| left.0.cmp(&right.0).then_with(|| left.1.cmp(&right.1)));
    let counts: Vec<Value> = families
        .iter()
        .map(|(_, _, family)| {
            json!({
                "id": family["id"],
                "name": family["name"],
                "itemCount": family["itemCount"],
            })
        })
        .collect();
    let family_values = families.into_iter().map(|(_, _, family)| family).collect();
    (family_values, json!(counts))
}

/// Aggregate read-only inventory: known responsibilities plus live installed
/// metadata, statuses, filters and pagination. No job is submitted and no
/// plugin code is loaded.
pub(crate) fn catalog(
    runtime: &Runtime,
    store: &Store,
    caller: &Caller,
    input: &Value,
) -> Result<Value, ApiError> {
    let params: CatalogInput = serde_json::from_value(input.clone())
        .map_err(|_| ApiError::invalid("invalid_input").path("/"))?;
    let query = params
        .q
        .as_deref()
        .map(|value| value.trim().to_lowercase())
        .filter(|value| !value.is_empty());
    if query
        .as_ref()
        .is_some_and(|value| value.chars().count() > 80)
    {
        return Err(ApiError::invalid("invalid_filter").path("/q"));
    }
    if let Some(plugin_type) = &params.plugin_type
        && !matches!(plugin_type.as_str(), "source" | "transform" | "sink")
    {
        return Err(ApiError::invalid("invalid_filter").path("/type"));
    }
    if let Some(capability) = &params.capability
        && !matches!(
            capability.as_str(),
            "read" | "write_events" | "mirror" | "source" | "cdc" | "sink" | "stream" | "transform"
        )
    {
        return Err(ApiError::invalid("invalid_filter").path("/capability"));
    }
    if let Some(status) = &params.status
        && !matches!(
            status.as_str(),
            "all"
                | "installed"
                | "enabled"
                | "registered"
                | "not_installed"
                | "disabled"
                | "uninstalled"
        )
    {
        return Err(ApiError::invalid("invalid_filter").path("/status"));
    }
    if params
        .family
        .as_deref()
        .is_some_and(|family| family.is_empty() || family.chars().count() > 96)
    {
        return Err(ApiError::invalid("invalid_filter").path("/family"));
    }
    let page = params.page.unwrap_or(1);
    if !(1..=1000).contains(&page) {
        return Err(ApiError::invalid("invalid_page").path("/page"));
    }
    let page_size = params.page_size.unwrap_or(DEFAULT_CATALOG_PAGE as u64) as usize;
    if !(1..=MAX_CATALOG_PAGE).contains(&page_size) {
        return Err(ApiError::invalid("invalid_page_size").path("/pageSize"));
    }
    let (revision, records) = runtime.plugin_list().map_err(ApiError::from_plugin)?;
    let all = catalog_entries(runtime, store, caller, &records);
    let uninstalled_count = records.iter().filter(|record| record.uninstalled).count();
    let installed = records.len().saturating_sub(uninstalled_count);
    let enabled = records
        .iter()
        .filter(|record| record.enabled && !record.uninstalled)
        .count();
    let known_total = responsibility::KNOWN.len();
    let registered = all
        .iter()
        .filter(|entry| entry["registered"].as_bool().unwrap_or(false))
        .count();
    let mut matched: Vec<Value> = all
        .into_iter()
        .filter(|entry| entry_matches(entry, &params, query.as_deref()))
        .collect();
    let total = matched.len();
    let (families, family_counts) = family_catalog(&matched);
    let offset = (page as usize - 1).saturating_mul(page_size);
    let start = offset.min(total);
    let end = (start + page_size).min(total);
    let page_items: Vec<Value> = matched.drain(start..end).collect();
    let has_more = end < total;
    let runtime_projection = runtime_state(runtime, None);
    Ok(json!({
        "schema": "flowra.plugin-catalog@1",
        "generatedAtMs": unix_ms(),
        "catalogRevision": revision,
        "pluginsAvailable": runtime.has_plugins(),
        "summary": {
            "known": known_total,
            "inventory": total,
            "installed": installed,
            "uninstalled": uninstalled_count,
            "enabled": enabled,
            "registered": registered,
            "families": family_counts.as_array().map_or(0, Vec::len),
            "matched": total,
            "notInstalledKnown": known_total.saturating_sub(installed.min(known_total)),
        },
        "families": families,
        "items": page_items,
        "page": page,
        "pageSize": page_size,
        "total": total,
        "hasMore": has_more,
        "nextCursor": has_more.then(|| (offset + page_size).to_string()),
        "filters": {
            "q": params.q,
            "type": params.plugin_type,
            "capability": params.capability,
            "status": params.status.unwrap_or_else(|| "all".to_owned()),
            "family": params.family,
        },
        "registry": {
            "workersAvailable": runtime.control.is_some() && runtime.role == crate::Role::Coordinator,
            "source": "在线/最近离线 Worker 的注册目录快照；不代表运行时已加载。",
        },
        "runtime": runtime_projection.clone(),
        "boundaries": {
            "discoveryReadOnly": true,
            "executesPluginCode": false,
            "runtimeLoading": runtime_projection.clone(),
            "offlineImport": {
                "available": runtime.has_plugins() && runtime.role == crate::Role::Coordinator,
                "owner": "T11",
                "operations": [
                    "plugins.import.begin",
                    "plugins.import.chunk",
                    "plugins.import.status",
                    "plugins.import.preview",
                    "plugins.import.commit",
                    "plugins.import.abort"
                ],
                "note": "T11 已交付管理员浏览器离线导入（分阶段上传→静态预览→确认登记）、依赖解析、启停/升级/回退与引用检查后的卸载；既有 plugins.install CLI/API 渠道保持兼容。导入不执行插件代码、不联网，运行时加载/卸载仍由 T12 交付。",
            },
            "runtimeLoad": {
                "available": runtime_projection["available"],
                "owner": "T12",
                "note": "T12 已交付：按任务加载/卸载插件代码、引用计数、释放时限与缓存上限；运行时清单来自在线 Worker 的心跳快照，注册目录与安装目录都不等于已加载。",
            },
            "fixedVersions": "已发布作业固定 {id, version, digest}；停用/启用不改变既有任务记录，发现与详情读取也不会改写作业、同步、连接或发布计划。",
        },
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plugin::responsibility;

    fn input() -> CatalogInput {
        CatalogInput {
            q: None,
            plugin_type: None,
            capability: None,
            status: None,
            family: None,
            page: None,
            page_size: None,
        }
    }

    fn all_entries() -> Vec<Value> {
        responsibility::KNOWN
            .iter()
            .map(responsibility::known_entry)
            .collect()
    }

    #[test]
    fn catalog_family_groups_keep_kafka_capabilities_separate_and_complete() {
        let entries = all_entries();
        let (families, counts) = family_catalog(&entries);
        let kafka = families
            .iter()
            .find(|family| family["id"] == "kafka")
            .unwrap();
        assert_eq!(kafka["entryIds"].as_array().unwrap().len(), 3);
        let groups = kafka["capabilityGroups"].as_array().unwrap();
        assert_eq!(groups.len(), 3);
        for (index, expected) in ["read", "write_events", "mirror"].iter().enumerate() {
            assert_eq!(groups[index]["capability"], *expected);
            assert_eq!(groups[index]["entryIds"].as_array().unwrap().len(), 1);
        }
        let mysql = families
            .iter()
            .find(|family| family["id"] == "mysql")
            .unwrap();
        assert_eq!(mysql["itemCount"], 4);
        assert!(mysql["policy"].as_str().unwrap().contains("不静默升级"));
        assert_eq!(counts.as_array().unwrap().len(), families.len());
    }

    #[test]
    fn catalog_filters_cover_search_direction_capability_family_and_status() {
        let mut entries = all_entries();
        // Simulate one installed, enabled and registered entry to exercise
        // status matching without touching a plugin runtime.
        let normalize = entries
            .iter_mut()
            .find(|entry| {
                entry["id"] == "org.flowra.example.normalize" && entry["version"] == "0.1.0"
            })
            .unwrap();
        normalize["installed"] = json!(true);
        normalize["enabled"] = json!(true);
        normalize["registered"] = json!(true);
        normalize["schedulable"] = json!(true);

        let mut by_capability = input();
        by_capability.capability = Some("mirror".into());
        let matched: Vec<&Value> = entries
            .iter()
            .filter(|entry| entry_matches(entry, &by_capability, None))
            .collect();
        assert_eq!(matched.len(), 1);
        assert_eq!(matched[0]["id"], "org.flowra.kafka.mirror");

        let mut by_status = input();
        by_status.status = Some("registered".into());
        let matched: Vec<&Value> = entries
            .iter()
            .filter(|entry| entry_matches(entry, &by_status, None))
            .collect();
        assert_eq!(matched.len(), 1);
        assert_eq!(matched[0]["id"], "org.flowra.example.normalize");

        let mut by_type = input();
        by_type.plugin_type = Some("sink".into());
        assert_eq!(
            entries
                .iter()
                .filter(|entry| entry_matches(entry, &by_type, None))
                .count(),
            6
        );

        let mut by_family = input();
        by_family.family = Some("postgres".into());
        assert_eq!(
            entries
                .iter()
                .filter(|entry| entry_matches(entry, &by_family, None))
                .count(),
            2
        );

        let matched: Vec<&Value> = entries
            .iter()
            .filter(|entry| entry_matches(entry, &input(), Some("仅 Flowra JSON v1")))
            .collect();
        assert_eq!(matched.len(), 1);
        assert_eq!(matched[0]["capability"], "mirror");

        let mut not_installed = input();
        not_installed.status = Some("not_installed".into());
        assert_eq!(
            entries
                .iter()
                .filter(|entry| entry_matches(entry, &not_installed, None))
                .count(),
            entries.len() - 1
        );
    }

    #[test]
    fn responsibility_entries_never_claim_runtime_loading_or_fake_digest() {
        for entry in all_entries() {
            assert_eq!(entry["installed"], false);
            assert!(entry["digest"].is_null());
            assert_eq!(entry["runtime"]["available"], false);
            assert_eq!(entry["runtime"]["state"], "no_runtime_data");
            assert_eq!(entry["runtime"]["owner"], "T12");
            assert_eq!(entry["schedulable"], false);
            assert!(
                entry["boundary"]
                    .as_str()
                    .is_some_and(|text| !text.is_empty())
            );
        }
    }

    #[test]
    fn kafka_mirror_and_event_sink_are_never_merged_into_one_capability() {
        let entries = all_entries();
        let sink = entries
            .iter()
            .find(|entry| entry["id"] == "org.flowra.kafka.sink")
            .unwrap();
        let mirror = entries
            .iter()
            .find(|entry| entry["id"] == "org.flowra.kafka.mirror")
            .unwrap();
        assert_eq!(sink["capability"], "write_events");
        assert_eq!(mirror["capability"], "mirror");
        assert_ne!(sink["eventSemantics"], mirror["eventSemantics"]);
        assert!(sink["formats"].to_string().contains("Canal"));
        assert!(mirror["formats"].to_string().contains("仅 Flowra"));
        assert!(sink["boundary"].as_str().unwrap().contains("不是同一能力"));
    }
}
