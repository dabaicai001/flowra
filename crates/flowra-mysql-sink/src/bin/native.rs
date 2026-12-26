//! Trusted resident Rust native sink (`rust-sink-v1`, protocol native-v1).
//! One process instance keeps its target MySQL pool, shared metadata/object
//! clients and vault-resolved profile alive across batches.

use flowra_mysql_sink::{
    MysqlSink, SchemaPolicy, TargetFence, validate_batch_handle, validate_test_input,
};
use flowra_native_sdk::{NativePlugin, NativeRequest, PluginError, serve};
use serde_json::Value;

struct SinkPlugin {
    runtime: tokio::runtime::Runtime,
    sink: Option<MysqlSink>,
    profile_name: Option<String>,
}

fn profile_name(config: &Value) -> Result<&str, PluginError> {
    let Some(name) = config.get("profile").and_then(Value::as_str) else {
        return Err(PluginError::at("invalid_profile", "/config/profile"));
    };
    if name.is_empty()
        || name.len() > 64
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
    {
        return Err(PluginError::at("invalid_profile", "/config/profile"));
    }
    Ok(name)
}

async fn sink<'a>(
    slot: &'a mut Option<MysqlSink>,
    current: &'a mut Option<String>,
    name: &str,
) -> Result<&'a MysqlSink, PluginError> {
    if current.as_deref() != Some(name) {
        let profile = flowra_mysql_source::load_profile(name)?;
        *slot = Some(MysqlSink::open(profile).await?);
        *current = Some(name.to_owned());
    }
    slot.as_ref()
        .ok_or_else(|| PluginError::new("sink_unavailable"))
}

async fn dispatch(
    request: NativeRequest,
    slot: &mut Option<MysqlSink>,
    current: &mut Option<String>,
) -> Result<Value, PluginError> {
    if !request.config.is_object() {
        return Err(PluginError::at("invalid_config", "/config"));
    }
    let policy = SchemaPolicy::from_config(&request.config)?;
    let profile = profile_name(&request.config)?;
    let operation = request.operation.as_str();
    if !matches!(operation, "apply" | "rebase" | "inspect" | "test") {
        return Err(PluginError::at(
            "unsupported_operation",
            format!("/operation/{operation}"),
        ));
    }
    let mut input = request.input;
    let require_empty = match input
        .as_object_mut()
        .and_then(|object| object.remove("requireEmpty"))
    {
        None => false,
        Some(Value::Bool(true)) if operation == "apply" => true,
        _ => return Err(PluginError::at("invalid_input", "/input/requireEmpty")),
    };
    let batch = if matches!(operation, "apply" | "rebase" | "inspect") {
        Some(validate_batch_handle(&input)?)
    } else {
        None
    };
    let table = if operation == "test" {
        Some(validate_test_input(&input)?)
    } else {
        None
    };
    let retention = match request.config.get("ledger_retention_batches") {
        None => Some(0),
        Some(value) => value
            .as_u64()
            .filter(|value| *value <= 1_000_000)
            .map(Some)
            .ok_or_else(|| {
                PluginError::at(
                    "invalid_ledger_retention",
                    "/config/ledger_retention_batches",
                )
            })?,
    };
    let fence = if matches!(operation, "apply" | "rebase") {
        TargetFence::from_env()?
    } else {
        None
    };
    let sink = sink(slot, current, profile).await?;
    match operation {
        "apply" => {
            sink.apply_guarded(
                batch.as_deref().unwrap_or_default(),
                policy,
                retention,
                fence.as_ref(),
                require_empty,
            )
            .await
        }
        "rebase" => {
            sink.rebase_with_fence(batch.as_deref().unwrap_or_default(), policy, fence.as_ref())
                .await
        }
        "inspect" => {
            sink.inspect(batch.as_deref().unwrap_or_default(), policy)
                .await
        }
        "test" => sink.test(table.flatten().as_deref()).await,
        _ => Err(PluginError::new("unsupported_operation")),
    }
}

impl NativePlugin for SinkPlugin {
    fn create() -> Result<Self, PluginError> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map_err(|_| PluginError::new("runtime_unavailable"))?;
        Ok(Self {
            runtime,
            sink: None,
            profile_name: None,
        })
    }

    fn handle(&mut self, request: NativeRequest) -> Result<Value, PluginError> {
        self.runtime
            .block_on(dispatch(request, &mut self.sink, &mut self.profile_name))
    }
}

fn main() {
    serve::<SinkPlugin>();
}
