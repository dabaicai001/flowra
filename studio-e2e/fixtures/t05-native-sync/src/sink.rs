//! Deterministic T05 managed-sync target fixture. It validates managed target
//! fences and batch handles, returns the exact `sink` envelope required by the
//! checkpoint protocol, and can fail the first apply for selected sync IDs.
//! It has no database and declares at-least-once output only.

mod common;

use common::{base_handle, first_attempt, incremental_handle, parse_table_map};
use flowra_native_sdk::{NativePlugin, NativeRequest, PluginError, serve};
use serde_json::{Value, json};

struct Sink;

fn text<'a>(config: &'a Value, key: &str, default: &'a str) -> &'a str {
    config.get(key).and_then(Value::as_str).unwrap_or(default)
}

fn rows(config: &Value) -> u64 {
    config.get("rows").and_then(Value::as_u64).unwrap_or(4)
}

fn table_for(config: &Value, sync_id: &str) -> Result<String, PluginError> {
    if let Some(table) = parse_table_map(text(config, "table_map", ""))
        .into_iter()
        .find_map(|(id, table)| (id == sync_id).then_some(table))
    {
        return Ok(table);
    }
    let fallback = text(config, "default_table", "");
    if fallback.is_empty() {
        return Err(PluginError::new("fixture_unknown_table"));
    }
    Ok(fallback.to_owned())
}

fn fence() -> Result<(String, u64, u64), PluginError> {
    let raw = std::env::var("FLOWRA_NATIVE_SYNC_FENCE")
        .map_err(|_| PluginError::new("fixture_sync_fence_missing"))?;
    let value: Value =
        serde_json::from_str(&raw).map_err(|_| PluginError::new("fixture_sync_fence_invalid"))?;
    Ok((
        value["syncId"]
            .as_str()
            .ok_or_else(|| PluginError::new("fixture_sync_fence_invalid"))?
            .to_owned(),
        value["generation"]
            .as_u64()
            .ok_or_else(|| PluginError::new("fixture_sync_fence_invalid"))?,
        value["attempt"]
            .as_u64()
            .ok_or_else(|| PluginError::new("fixture_sync_fence_invalid"))?,
    ))
}

fn output() -> Value {
    json!({"level": "at_least_once"})
}

fn apply(config: &Value, input: &Value) -> Result<Value, PluginError> {
    let (sync_id, generation, attempt) = fence()?;
    let table = table_for(config, &sync_id)?;
    let batch = input
        .get("batch")
        .and_then(Value::as_str)
        .ok_or_else(|| PluginError::new("fixture_batch_required"))?;
    if batch.len() != 32 || !batch.bytes().all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase()) {
        return Err(PluginError::new("fixture_batch_invalid"));
    }
    let snapshot_id = format!("{sync_id}-g{generation}");
    let count = rows(config);
    let base = base_handle(&snapshot_id, &table, count);
    let incremental = incremental_handle(&snapshot_id, &table, count);
    let fail_syncs = text(config, "fail_syncs", "");
    if fail_syncs.split(',').any(|item| item.trim() == sync_id) {
        let marker = format!("sink-fail|{sync_id}|g{generation}");
        if first_attempt(text(config, "state_dir", ""), &marker)? {
            return Err(PluginError::new("fixture_target_apply_failed"));
        }
    }
    let (parent, seq, written, kind) = if batch == base {
        (Value::Null, 1_u64, count, "base")
    } else if batch == incremental {
        (json!(base), 2_u64, 1_u64, "incremental")
    } else {
        return Err(PluginError::new("fixture_unknown_batch"));
    };
    Ok(json!({
        "sink": {
            "handle": batch,
            "table": table,
            "parent": parent,
            "applied": true,
            "alreadyApplied": false,
            "seq": seq,
            "rows": written,
            "rowsAffected": written,
            "written": written,
            "deleted": 0,
            "transactions": 1,
            "schemaVersion": 1,
            "output": output(),
            "fixture": {"kind": kind, "attempt": attempt, "syncId": sync_id}
        }
    }))
}

impl NativePlugin for Sink {
    fn create() -> Result<Self, PluginError> {
        Ok(Self)
    }

    fn handle(&mut self, request: NativeRequest) -> Result<Value, PluginError> {
        match request.operation.as_str() {
            "test" => {
                if text(&request.config, "fail_test", "") == "tls_certificate_rejected" {
                    return Err(PluginError::detail(
                        "tls_certificate_rejected",
                        Some("/config/fail_test".to_owned()),
                        "证书校验失败（隔离测试夹具）；请核对 CA、服务器名与证书有效期。",
                    ));
                }
                Ok(json!({
                    "sink": {
                        "connected": true,
                        "tableExists": true,
                        "columns": [
                            {"name": "id", "type": "integer", "native": "bigint", "nullable": false, "primary": true},
                            {"name": "name", "type": "string", "native": "varchar(64)", "nullable": false, "primary": false}
                        ],
                        "output": output()
                    }
                }))
            }
            "inspect" => Ok(json!({"sink": {"schemaStatus": "match", "output": output()}})),
            "apply" => apply(&request.config, &request.input),
            "rebase" => Err(PluginError::new("fixture_rebase_not_supported")),
            _ => Err(PluginError::new("unsupported_operation")),
        }
    }
}

fn main() {
    serve::<Sink>();
}
