//! Trusted resident Rust native plugin (`rust-source-v1`, protocol native-v1).
//! The process is started by the Flowra Worker under OS quotas; one instance
//! serves all requests of the allocation and reuses the MySQL pool, shared
//! metadata store and object-store client between calls.

use flowra_mysql_source::{Connector, Limits, load_profile};
use flowra_native_sdk::{NativePlugin, NativeRequest, PluginError, serve};
use serde_json::Value;

struct SourcePlugin {
    runtime: tokio::runtime::Runtime,
    connector: Option<Connector>,
    profile_name: Option<String>,
}

fn config_text<'a>(config: &'a Value, key: &str, default: &'a str) -> &'a str {
    config.get(key).and_then(Value::as_str).unwrap_or(default)
}

fn profile_name(config: &Value) -> Result<&str, PluginError> {
    config
        .get("profile")
        .and_then(Value::as_str)
        .filter(|name| !name.is_empty())
        .ok_or_else(|| PluginError::at("required_field", "/config/profile"))
}

async fn connector<'a>(
    slot: &'a mut Option<Connector>,
    current: &'a mut Option<String>,
    name: &str,
) -> Result<&'a Connector, PluginError> {
    if current.as_deref() != Some(name) {
        let profile = load_profile(name)?;
        *slot = Some(Connector::open(profile).await?);
        *current = Some(name.to_owned());
    }
    slot.as_ref()
        .ok_or_else(|| PluginError::new("connector_unavailable"))
}

async fn dispatch(
    request: NativeRequest,
    slot: &mut Option<Connector>,
    current: &mut Option<String>,
) -> Result<Value, PluginError> {
    let config = &request.config;
    let name = profile_name(config)?;
    let limits = Limits::from_config(config)?;
    let follow = config
        .get("follow_seconds")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    if follow > 10 {
        return Err(PluginError::at(
            "invalid_follow_seconds",
            "/config/follow_seconds",
        ));
    }
    let connector = connector(slot, current, name).await?;
    match request.operation.as_str() {
        "discover" => {
            let table = config_text(config, "table", "");
            let cdc = config
                .get("cdc")
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty());
            connector
                .discover_catalog(
                    (!table.is_empty()).then_some(table),
                    cdc,
                    &limits,
                    request.input.get("groupDiscovery") == Some(&Value::Bool(true)),
                )
                .await
        }
        "read" => {
            let table = config_text(config, "table", "");
            if table.is_empty() {
                return Err(PluginError::at("table_required", "/config/table"));
            }
            let limit = request
                .input
                .get("limit")
                .and_then(Value::as_u64)
                .unwrap_or(5);
            let after = request
                .input
                .get("after")
                .or_else(|| request.input.get("offset"))
                .and_then(|value| match value {
                    Value::String(text) => Some(text.clone()),
                    Value::Number(number) => Some(number.to_string()),
                    _ => None,
                });
            connector
                .preview(table, limit, after.as_deref(), &limits)
                .await
        }
        "snapshot" => {
            let table = config_text(config, "table", "");
            if table.is_empty() {
                return Err(PluginError::at("table_required", "/config/table"));
            }
            let snapshot_id = request
                .input
                .get("snapshotId")
                .and_then(Value::as_str)
                .ok_or_else(|| PluginError::at("invalid_snapshot_id", "/input/snapshotId"))?;
            let cdc = config
                .get("cdc")
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty());
            if follow > 0 {
                return Err(PluginError::detail(
                    "follow_not_supported",
                    Some("/config/follow_seconds".into()),
                    "P04 native connector returns committed batches; continuous follow remains P06/P10",
                ));
            }
            if let Some(range) = request.input.get("rangePlan") {
                if cdc != Some("start") {
                    return Err(PluginError::at("range_base_required", "/config/cdc"));
                }
                return connector
                    .range_snapshot(table, snapshot_id, range, &limits)
                    .await;
            }
            let result = connector.snapshot(table, snapshot_id, cdc, &limits).await?;
            Ok(result.result)
        }
        other => Err(PluginError::at(
            "unsupported_operation",
            format!("/operation/{other}"),
        )),
    }
}

impl NativePlugin for SourcePlugin {
    fn create() -> Result<Self, PluginError> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map_err(|_| PluginError::new("runtime_unavailable"))?;
        Ok(Self {
            runtime,
            connector: None,
            profile_name: None,
        })
    }

    fn handle(&mut self, request: NativeRequest) -> Result<Value, PluginError> {
        let outcome = self.runtime.block_on(dispatch(
            request,
            &mut self.connector,
            &mut self.profile_name,
        ));
        if let Some(connector) = &self.connector {
            let _ = connector;
        }
        outcome
    }
}

fn main() {
    serve::<SourcePlugin>();
}
