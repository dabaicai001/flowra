//! T11 management operations: bounded chunked offline import, static preview,
//! atomic confirmation, uninstall with reference checks and version switching.
//!
//! Every operation here is a Coordinator catalog mutation/read only. None
//! submits a job, sends a control order, starts a process, instantiates WASM
//! or performs network I/O (the only network is the management/Studio channel
//! that delivered the request). Permission, idempotency (`requestId`), audit
//! and confirmation-free replay are enforced by the generic invoke pipeline.

use super::plugin_catalog;
use super::server::{ApiError, Caller};
use super::store::Store;
use crate::plugin::import;
use crate::plugin::{valid_plugin_id, valid_version};
use crate::runtime::{Runtime, plugin_summary};
use serde::Deserialize;
use serde_json::{Value, json};

fn parse<T: serde::de::DeserializeOwned>(input: &Value, path: &str) -> Result<T, ApiError> {
    serde_json::from_value(input.clone()).map_err(|_| ApiError::invalid("invalid_input").path(path))
}

fn valid_ref(id: &str, version: &str) -> Result<(), ApiError> {
    if !valid_plugin_id(id) {
        return Err(ApiError::invalid("invalid_plugin_id").path("/id"));
    }
    if !valid_version(version) {
        return Err(ApiError::invalid("invalid_version").path("/version"));
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct BeginInput {
    #[serde(default)]
    file_name: Option<String>,
    size: u64,
    #[serde(default)]
    chunk_size: Option<u64>,
    #[serde(default)]
    sha256: Option<String>,
}

pub(crate) fn begin(runtime: &Runtime, caller: &Caller, input: &Value) -> Result<Value, ApiError> {
    let params: BeginInput = parse(input, "/")?;
    runtime
        .with_plugin_store(|store| {
            import::begin_upload(
                store,
                &caller.identity,
                params.file_name.as_deref(),
                params.size,
                params.chunk_size,
                params.sha256.as_deref(),
            )
        })
        .map_err(ApiError::from_plugin)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ChunkInput {
    upload_id: String,
    index: u64,
    data: String,
    #[serde(default)]
    sha256: Option<String>,
}

pub(crate) fn chunk(runtime: &Runtime, input: &Value) -> Result<Value, ApiError> {
    let params: ChunkInput = parse(input, "/")?;
    runtime
        .with_plugin_store(|store| {
            import::put_chunk(
                store,
                &params.upload_id,
                params.index,
                &params.data,
                params.sha256.as_deref(),
            )
        })
        .map_err(ApiError::from_plugin)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct UploadInput {
    upload_id: String,
}

pub(crate) fn status(runtime: &Runtime, input: &Value) -> Result<Value, ApiError> {
    let params: UploadInput = parse(input, "/")?;
    runtime
        .with_plugin_store(|store| import::upload_status(store, &params.upload_id))
        .map_err(ApiError::from_plugin)
}

pub(crate) fn preview(runtime: &Runtime, input: &Value) -> Result<Value, ApiError> {
    let params: UploadInput = parse(input, "/")?;
    runtime
        .with_plugin_store(|store| import::preview_upload(store, &params.upload_id))
        .map_err(ApiError::from_plugin)
}

pub(crate) fn abort(runtime: &Runtime, input: &Value) -> Result<Value, ApiError> {
    let params: UploadInput = parse(input, "/")?;
    runtime
        .with_plugin_store(|store| import::abort_upload(store, &params.upload_id))
        .map_err(ApiError::from_plugin)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CommitInput {
    upload_id: String,
    expected_digest: String,
    expected_archive_sha256: String,
}

pub(crate) fn commit(runtime: &Runtime, input: &Value) -> Result<Value, ApiError> {
    let params: CommitInput = parse(input, "/")?;
    runtime
        .with_plugin_store(|store| {
            import::commit_upload(
                store,
                &params.upload_id,
                &params.expected_digest,
                &params.expected_archive_sha256,
            )
        })
        .map_err(ApiError::from_plugin)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SwitchInput {
    id: String,
    from_version: String,
    to_version: String,
    direction: String,
}

/// Switch the schedulable version (upgrade/rollback). The store validates the
/// semver direction, that `fromVersion` is the active enabled version, that
/// the target is installed and its dependencies are satisfied, then flips the
/// enabled flags in one catalog revision. Old versions/artifacts stay.
pub(crate) fn switch(runtime: &Runtime, input: &Value) -> Result<Value, ApiError> {
    let params: SwitchInput = parse(input, "/")?;
    valid_ref(&params.id, &params.from_version)?;
    valid_ref(&params.id, &params.to_version)?;
    let upgrade = match params.direction.as_str() {
        "upgrade" => true,
        "rollback" => false,
        _ => return Err(ApiError::invalid("invalid_direction").path("/direction")),
    };
    let (versions, revision) = runtime
        .with_plugin_store(|store| {
            store.switch_version(
                &params.id,
                &params.from_version,
                &params.to_version,
                upgrade,
            )
        })
        .map_err(ApiError::from_plugin)?;
    let mut rows = Vec::with_capacity(versions.len());
    let mut active = None;
    for record in &versions {
        let mut row = plugin_summary(record);
        row["current"] = json!(record.artifact.version == params.to_version);
        row["schedulable"] = json!(record.enabled && !record.uninstalled);
        if record.artifact.version == params.to_version {
            active = Some(plugin_summary(record));
        }
        rows.push(row);
    }
    Ok(json!({
        "id": params.id,
        "fromVersion": params.from_version,
        "toVersion": params.to_version,
        "direction": params.direction,
        "activeVersion": params.to_version,
        "revision": revision,
        "versions": rows,
        "plugin": active,
        "note": "已把目标版本设为可调度并停用同一 id 的其它已启用版本；旧版记录、制品对象与固定摘要全部保留，已发布任务不受影响。Worker 仍需重载目录后才能更新注册快照；运行时加载/驻留由 T12 负责。",
    }))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct UninstallInput {
    id: String,
    version: String,
}

fn reference_counts(references: &Value) -> (usize, usize, usize, usize) {
    let count = |key: &str| {
        references
            .pointer(&format!("/counts/{key}"))
            .and_then(Value::as_u64)
            .unwrap_or(0) as usize
    };
    (
        count("jobs"),
        count("syncs"),
        count("connections"),
        count("plans"),
    )
}

/// Uninstall one version after proving it is unreferenced. Refuses with
/// `plugin_in_use` and a structured reference list when jobs, published
/// plans, sync tasks, data connections or other installed plugins still use
/// it. An inconclusive (truncated) scan also refuses: absence of references
/// must be proven, not assumed.
pub(crate) fn uninstall(
    runtime: &Runtime,
    store: &Store,
    caller: &Caller,
    input: &Value,
) -> Result<Value, ApiError> {
    let params: UninstallInput = parse(input, "/")?;
    valid_ref(&params.id, &params.version)?;
    let (revision, existing) = runtime
        .plugin_record(&params.id, &params.version)
        .map_err(ApiError::from_plugin)?;
    let Some(existing) = existing else {
        return Err(ApiError::failed("plugin_not_found").path("/version"));
    };
    if existing.uninstalled {
        return Ok(json!({
            "id": params.id,
            "version": params.version,
            "uninstalled": true,
            "alreadyUninstalled": true,
            "revision": revision,
            "plugin": plugin_summary(&existing),
            "schedulable": false,
            "note": "该版本已是已卸载状态（幂等）；历史记录、固定摘要与制品对象保留。",
        }));
    }
    let references =
        plugin_catalog::reference_report(runtime, store, caller, &params.id, &params.version);
    let (jobs, syncs, connections, plans) = reference_counts(&references);
    let has_references = jobs + syncs + connections + plans > 0;
    let truncated = references["truncated"].as_bool().unwrap_or(false);
    let (_, records) = runtime.plugin_list().map_err(ApiError::from_plugin)?;
    let dependents: Vec<Value> = records
        .iter()
        .filter(|record| {
            !record.uninstalled
                && !(record.artifact.id == params.id && record.artifact.version == params.version)
                && record.manifest.dependencies.iter().any(|dependency| {
                    dependency.id == params.id && dependency.matches(&params.version)
                })
        })
        .map(|record| {
            json!({
                "id": record.artifact.id,
                "version": record.artifact.version,
                "enabled": record.enabled,
                "dependencies": record.manifest.dependencies,
            })
        })
        .collect();
    if has_references || !dependents.is_empty() || truncated {
        let mut reasons = Vec::new();
        if jobs > 0 {
            reasons.push(format!("{jobs} 个调度作业固定引用"));
        }
        if plans > 0 {
            reasons.push(format!("{plans} 个已发布计划固定引用"));
        }
        if syncs > 0 {
            reasons.push(format!("{syncs} 个同步任务固定引用"));
        }
        if connections > 0 {
            reasons.push(format!("{connections} 个数据连接绑定"));
        }
        if !dependents.is_empty() {
            reasons.push(format!("{} 个已安装插件声明依赖", dependents.len()));
        }
        if truncated && !has_references && dependents.is_empty() {
            reasons.push("引用扫描达到上限，无法证明未被引用".to_owned());
        }
        let code = if truncated && !has_references && dependents.is_empty() {
            "plugin_references_incomplete"
        } else {
            "plugin_in_use"
        };
        let message = format!(
            "{}@{} 仍被引用：{}。先迁移/删除引用对象或停用相关任务后再卸载；旧版与制品不会被删除。",
            params.id,
            params.version,
            reasons.join("、")
        );
        return Err(ApiError::conflict(code)
            .path("/version")
            .message(message)
            .details(json!({
                "id": params.id,
                "version": params.version,
                "reasons": reasons,
                "references": references,
                "dependents": dependents,
            })));
    }
    let (record, revision) = runtime
        .with_plugin_store(|store| store.uninstall(&params.id, &params.version))
        .map_err(ApiError::from_plugin)?;
    Ok(json!({
        "id": params.id,
        "version": params.version,
        "uninstalled": true,
        "alreadyUninstalled": false,
        "revision": revision,
        "uninstalledAtMs": record.uninstalled_at_ms,
        "plugin": plugin_summary(&record),
        "schedulable": false,
        "note": "已移出可调度目录（enabled=false, uninstalled=true）；历史记录、固定摘要与制品对象全部保留，resources get 仍可解析。同版同摘要重新导入可恢复为已启用。",
    }))
}
