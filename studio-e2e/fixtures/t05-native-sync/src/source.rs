//! Deterministic T05 managed-sync source fixture: base snapshot, one
//! incremental batch, then idle polls. `fail_tables` fails the first base
//! attempt for matching table names so the browser can verify per-table
//! failure, recovery, and idempotent retry.

mod common;

use common::{base_handle, first_attempt, incremental_handle};
use flowra_native_sdk::{NativePlugin, NativeRequest, PluginError, serve};
use serde_json::{Value, json};
use std::time::{SystemTime, UNIX_EPOCH};

struct Source;

fn text<'a>(config: &'a Value, key: &str, default: &'a str) -> &'a str {
    config.get(key).and_then(Value::as_str).unwrap_or(default)
}

fn rows(config: &Value) -> u64 {
    config.get("rows").and_then(Value::as_u64).unwrap_or(4)
}

fn now_micros() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_micros() as u64)
        .unwrap_or(0)
}

fn fails_once(config: &Value, table: &str, snapshot_id: &str) -> Result<(), PluginError> {
    let wanted = text(config, "fail_tables", "");
    if !wanted.split(',').any(|item| item.trim() == table) {
        return Ok(());
    }
    let marker = format!("source-fail|{snapshot_id}|{table}");
    if first_attempt(text(config, "state_dir", ""), &marker)? {
        return Err(PluginError::new("fixture_source_table_failed"));
    }
    Ok(())
}

fn schema() -> Value {
    json!([
        {"name": "id", "type": "integer", "native": "bigint", "nullable": false, "primary": true},
        {"name": "name", "type": "string", "native": "varchar(64)", "nullable": false, "primary": false}
    ])
}

fn snapshot(config: &Value, input: &Value) -> Result<Value, PluginError> {
    let table = text(config, "table", "");
    if table.is_empty() {
        return Err(PluginError::new("fixture_table_required"));
    }
    let snapshot_id = input
        .get("snapshotId")
        .and_then(Value::as_str)
        .unwrap_or("snapshot");
    let count = rows(config);
    let cdc = text(config, "cdc", "");
    let base = base_handle(snapshot_id, table, count);
    let incremental = incremental_handle(snapshot_id, table, count);
    if cdc.is_empty() || cdc == "start" || cdc == "snapshot" {
        fails_once(config, table, snapshot_id)?;
        return Ok(json!({
            "snapshot": {
                "snapshotId": snapshot_id,
                "table": table,
                "parent": null,
                "handle": base,
                "base": {"rowCount": count},
                "shardCount": 1,
                "position": {"file": format!("{table}.fixture"), "offset": count},
                "transactions": 1,
                "changes": count,
                "ddlEvents": 0,
                "sourceObservation": {
                    "lastCommitUs": now_micros(),
                    "windowBytes": 2048,
                    "remainingBytes": 0
                }
            }
        }));
    }
    if cdc == base {
        return Ok(json!({
            "snapshot": {
                "snapshotId": snapshot_id,
                "table": table,
                "parent": cdc,
                "handle": incremental,
                "position": {"file": format!("{table}.fixture"), "offset": count + 1},
                "transactions": 1,
                "changes": 1,
                "ddlEvents": 0,
                "sourceObservation": {
                    "lastCommitUs": now_micros(),
                    "windowBytes": 4096,
                    "remainingBytes": 0
                }
            }
        }));
    }
    if cdc == incremental {
        return Ok(json!({
            "snapshot": {
                "snapshotId": snapshot_id,
                "table": table,
                "parent": cdc,
                "idle": true,
                "position": {"file": format!("{table}.fixture"), "offset": count + 1},
                "transactions": 0,
                "changes": 0,
                "ddlEvents": 0,
                "sourceObservation": {
                    "lastCommitUs": 0,
                    "windowBytes": 0,
                    "remainingBytes": 0
                }
            }
        }));
    }
    Err(PluginError::new("fixture_unknown_cursor"))
}

impl NativePlugin for Source {
    fn create() -> Result<Self, PluginError> {
        Ok(Self)
    }

    fn handle(&mut self, request: NativeRequest) -> Result<Value, PluginError> {
        match request.operation.as_str() {
            "discover" => {
                if text(&request.config, "fail_test", "") == "tls_certificate_rejected" {
                    return Err(PluginError::detail(
                        "tls_certificate_rejected",
                        Some("/config/fail_test".to_owned()),
                        "证书校验失败（隔离测试夹具）；请核对 CA、服务器名与证书有效期。",
                    ));
                }
                // T08 slow-node injection: an explicit, bounded delay used by
                // the isolated E2E only. Absent/zero keeps T05 behavior intact.
                if let Some(delay) = request.config.get("slow_discover_ms").and_then(Value::as_u64) {
                    if delay > 0 {
                        std::thread::sleep(std::time::Duration::from_millis(delay.min(60_000)));
                    }
                }
                Ok(json!({
                    "schema": schema(),
                    "table": text(&request.config, "table", ""),
                    "preflight": {
                        "version": "8.0.0-fixture",
                        "format": "ROW",
                        "rowImage": "FULL",
                        "rowMetadata": "FULL",
                        "checksum": "CRC32",
                        "retentionSeconds": 86400,
                        "low": {"file": "fixture-bin.000001", "offset": 4}
                    }
                }))
            }
            "snapshot" => snapshot(&request.config, &request.input),
            _ => Err(PluginError::new("unsupported_operation")),
        }
    }
}

fn main() {
    serve::<Source>();
}
