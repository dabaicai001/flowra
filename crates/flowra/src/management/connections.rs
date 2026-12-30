//! Reusable data connections and controlled credential references (T06).
//!
//! A connection stores only non-sensitive configuration plus a credential
//! *reference*. Plaintext secret material can never enter the connection
//! record: `vault` entries live in the existing AES-256-GCM management vault,
//! and `worker-alias` entries stay opaque names whose values never leave the
//! Worker. Probes run on real Workers through the normal plugin job path; no
//! Worker id or timestamp is fabricated when no eligible Worker exists.

use super::server::{ApiError, Caller, node_items};
use super::settings::{CallerRole, Settings};
use super::store::{CONNECTION_STALE_REVISION, Store};
use crate::Role;
use crate::console::{Command, Submit};
use crate::dispatch::{
    AlgorithmRef, DEFAULT_POOL, PLUGIN, Placement, PlacementMode, Priority, Scheduling,
    UnitResources,
};
use crate::plugin::{PluginRecord, RunPayload};
use crate::runtime::{Runtime, unix_ms};
use flowra_security::vault::SecretValue;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;
use std::path::Path;
use std::time::{Duration, Instant};

const MAX_CONNECTION_ID_LEN: usize = 32;
const MAX_NAME_CHARS: usize = 80;
const MAX_CONFIG_BYTES: usize = 16 * 1024;
const MAX_CONFIG_DEPTH: usize = 4;
const MAX_CONFIG_ENTRIES: usize = 64;
const MAX_CONFIG_ITEMS: usize = 32;
const MAX_CONFIG_STRING: usize = 2048;
const MAX_SECRET_BYTES: usize = 64 * 1024;
const MAX_REFERENCE_ITEMS: usize = 64;
const TEST_WAIT_MS: u64 = 1_200;
const VAULT_PREFIX: &str = "connection.";

/// Keys whose normalized form marks plaintext credential material. Rejecting
/// them keeps secrets in the vault or Worker-private alias instead of the
/// shared management store, sync records, audit events or API responses.
const SECRET_KEY_MARKERS: &[&str] = &[
    "password",
    "passwd",
    "pwd",
    "secret",
    "token",
    "apikey",
    "privatekey",
    "accesskey",
    "secretkey",
    "connectionstring",
    "credential",
    "passphrase",
    "authorization",
    "bearer",
    "cookie",
    "sessionkey",
    "masterkey",
];

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct PluginRef {
    pub id: String,
    pub version: String,
}

impl PluginRef {
    fn key(&self) -> String {
        format!("{}@{}", self.id, self.version)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct CredentialRef {
    mode: String,
    #[serde(rename = "ref", default, skip_serializing_if = "Option::is_none")]
    reference: Option<String>,
    #[serde(default)]
    version: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    rotated_at_ms: Option<u64>,
}

impl CredentialRef {
    fn none() -> Self {
        Self {
            mode: "none".into(),
            reference: None,
            version: 0,
            rotated_at_ms: None,
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct TestError {
    code: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    message: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct TestRecord {
    state: String,
    #[serde(default)]
    job_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    worker_id: Option<String>,
    #[serde(default)]
    started_at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tested_at_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    duration_ms: Option<u64>,
    #[serde(default)]
    operation: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    plugin: Option<PluginRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    result: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    error: Option<TestError>,
}

fn empty_object() -> Value {
    Value::Object(Map::new())
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ConnectionRecord {
    pub id: String,
    name: String,
    side: String,
    plugin: PluginRef,
    #[serde(default)]
    category: String,
    #[serde(default = "empty_object")]
    config: Value,
    credential: CredentialRef,
    revision: u64,
    created_at_ms: u64,
    updated_at_ms: u64,
    created_by: String,
    updated_by: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_test: Option<TestRecord>,
    #[serde(default)]
    test_generation: u64,
    #[serde(skip)]
    storage_revision: std::cell::Cell<Option<u64>>,
}

impl ConnectionRecord {
    fn new(id: &str, identity: &str, now: u64) -> Self {
        Self {
            id: id.to_owned(),
            name: String::new(),
            side: String::new(),
            plugin: PluginRef {
                id: String::new(),
                version: String::new(),
            },
            category: String::new(),
            config: empty_object(),
            credential: CredentialRef::none(),
            revision: 0,
            created_at_ms: now,
            updated_at_ms: now,
            created_by: identity.to_owned(),
            updated_by: identity.to_owned(),
            last_test: None,
            test_generation: 0,
            storage_revision: std::cell::Cell::new(None),
        }
    }
}

#[derive(Debug, Default)]
struct ConnectionRefs {
    items: Vec<Value>,
    total: usize,
    truncated: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CredentialInput {
    mode: String,
    #[serde(default)]
    alias: Option<String>,
    #[serde(default)]
    secret: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SaveInput {
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    side: Option<String>,
    #[serde(default)]
    plugin: Option<PluginRef>,
    #[serde(default)]
    config: Option<Value>,
    #[serde(default)]
    credential: Option<CredentialInput>,
    #[serde(default)]
    expected_revision: Option<u64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct TestInput {
    id: String,
    #[serde(default)]
    worker_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RotateInput {
    id: String,
    expected_revision: u64,
    secret: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DeleteInput {
    id: String,
    expected_revision: u64,
}

fn invalid(code: &str, path: &str) -> ApiError {
    ApiError::invalid(code).path(path)
}

fn required(path: &str) -> ApiError {
    ApiError::invalid("required_field")
        .path(path)
        .message("缺少必填字段")
}

fn store_error() -> ApiError {
    ApiError::failed("management_store_error")
}

fn conflict(code: &str, path: &str, message: &str) -> ApiError {
    ApiError::conflict(code).path(path).message(message)
}

fn parse<T: DeserializeOwned>(input: &Value) -> Result<T, ApiError> {
    serde_json::from_value(input.clone()).map_err(|_| ApiError::invalid("invalid_input").path("/"))
}

fn vault_unavailable() -> ApiError {
    ApiError::unavailable("vault_unavailable")
        .retryable(false)
        .path("/credential")
        .message("未配置或无法打开管理加密密钥库；请由管理员配置 management.vault 与密钥文件后重试，或改用 Worker 私有别名引用。")
}

fn escape_pointer(key: &str) -> String {
    key.replace('~', "~0").replace('/', "~1")
}

fn normalized_key(key: &str) -> String {
    key.chars()
        .filter(|character| character.is_ascii_alphanumeric())
        .flat_map(char::to_lowercase)
        .collect()
}

fn secret_key(key: &str) -> bool {
    let normalized = normalized_key(key);
    SECRET_KEY_MARKERS
        .iter()
        .any(|marker| normalized.contains(marker))
}

fn uri_userinfo(value: &str) -> bool {
    for part in value.split("://").skip(1) {
        let end = part.find(['/', '?', '#']).unwrap_or(part.len());
        let authority = &part[..end];
        if let Some(at) = authority.rfind('@') {
            let userinfo = &authority[..at];
            if userinfo.contains(':') {
                return true;
            }
        }
    }
    false
}

fn suspicious_value(value: &str) -> bool {
    let lower = value.to_ascii_lowercase();
    (value.contains("-----BEGIN") && lower.contains("private key"))
        || lower.contains("password=")
        || lower.contains("passwd=")
        || lower.contains("pwd=")
        || lower.contains("secret=")
        || lower.contains("token=")
        || uri_userinfo(value)
}

fn validate_config_value(
    value: &Value,
    path: &str,
    depth: usize,
    budget: &mut usize,
) -> Result<(), ApiError> {
    if depth > MAX_CONFIG_DEPTH {
        return Err(invalid("config_too_deep", path));
    }
    match value {
        Value::Object(map) => {
            for (key, item) in map {
                *budget = budget
                    .checked_sub(1)
                    .ok_or_else(|| invalid("config_too_large", path))?;
                let pointer = format!("{path}/{}", escape_pointer(key));
                if secret_key(key) {
                    return Err(invalid("sensitive_field_rejected", &pointer).message(
                        "连接配置只允许非敏感字段；密码、令牌、密钥或连接串请改用受控密钥引用。",
                    ));
                }
                validate_config_value(item, &pointer, depth + 1, budget)?;
            }
        }
        Value::Array(items) => {
            if items.len() > MAX_CONFIG_ITEMS {
                return Err(invalid("config_too_large", path));
            }
            for (index, item) in items.iter().enumerate() {
                *budget = budget
                    .checked_sub(1)
                    .ok_or_else(|| invalid("config_too_large", path))?;
                validate_config_value(item, &format!("{path}/{index}"), depth + 1, budget)?;
            }
        }
        Value::String(text) => {
            if text.len() > MAX_CONFIG_STRING {
                return Err(invalid("config_too_large", path));
            }
            if suspicious_value(text) {
                return Err(invalid("sensitive_value_rejected", path).message(
                    "连接配置值看起来包含凭证或连接串；请移除明文凭证并改用受控密钥引用。",
                ));
            }
        }
        _ => {}
    }
    Ok(())
}

fn validate_config(value: &Value, path: &str) -> Result<(), ApiError> {
    if !value.is_object() {
        return Err(
            invalid("invalid_type", path).message("连接配置必须是非敏感字段组成的 JSON 对象。")
        );
    }
    let bytes = serde_json::to_vec(value)
        .map(|bytes| bytes.len())
        .unwrap_or(usize::MAX);
    if bytes > MAX_CONFIG_BYTES {
        return Err(invalid("config_too_large", path));
    }
    let mut budget = MAX_CONFIG_ENTRIES;
    validate_config_value(value, path, 0, &mut budget)
}

fn valid_connection_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= MAX_CONNECTION_ID_LEN
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
        && id
            .bytes()
            .next()
            .is_some_and(|byte| byte.is_ascii_alphanumeric())
        && !id.ends_with('.')
}

fn valid_side(side: &str) -> bool {
    matches!(side, "source" | "sink")
}

fn valid_alias(alias: &str) -> bool {
    (1..=64).contains(&alias.len())
        && alias
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

fn validate_name(name: &str) -> Result<String, ApiError> {
    let trimmed = name.trim();
    if trimmed.is_empty() {
        return Err(required("/name"));
    }
    if trimmed.chars().count() > MAX_NAME_CHARS
        || trimmed.chars().any(|character| character.is_control())
    {
        return Err(invalid("invalid_name", "/name").message("连接名称需为 1–80 个可见字符。"));
    }
    Ok(trimmed.to_owned())
}

fn validate_secret(secret: &str) -> Result<(), ApiError> {
    let bytes = secret.len();
    if bytes == 0 || bytes > MAX_SECRET_BYTES {
        return Err(invalid("invalid_secret", "/secret")
            .message("密钥值长度需为 1–65536 字节；值不会回显或写入连接记录。"));
    }
    Ok(())
}

fn vault_secret_name(id: &str) -> String {
    format!("{VAULT_PREFIX}{id}")
}

fn decode_record(
    (value, revision): (Value, Option<u64>),
) -> Result<ConnectionRecord, &'static str> {
    let record: ConnectionRecord =
        serde_json::from_value(value).map_err(|_| "connection_store_corrupt")?;
    record.storage_revision.set(revision);
    Ok(record)
}

fn load_record(store: &Store, id: &str) -> Result<Option<ConnectionRecord>, &'static str> {
    store.connection_record(id)?.map(decode_record).transpose()
}

fn load_all(store: &Store) -> Result<Vec<ConnectionRecord>, &'static str> {
    store
        .connection_records()?
        .into_iter()
        .map(decode_record)
        .collect()
}

fn store_record(store: &Store, record: &ConnectionRecord) -> Result<(), &'static str> {
    let value = serde_json::to_value(record).map_err(|_| "connection_encode_error")?;
    let revision = store.save_connection_record(&value, record.storage_revision.get())?;
    record.storage_revision.set(revision);
    Ok(())
}

fn new_connection_id(store: &Store) -> Result<String, ApiError> {
    for _ in 0..8 {
        let mut bytes = [0u8; 4];
        getrandom::fill(&mut bytes).map_err(|_| ApiError::failed("randomness_unavailable"))?;
        let id = format!("conn-{:08x}", u32::from_be_bytes(bytes));
        if store
            .connection_record(&id)
            .map_err(|_| store_error())?
            .is_none()
        {
            return Ok(id);
        }
    }
    Err(ApiError::failed("connection_id_unavailable"))
}

fn plugin_for_side(
    runtime: &Runtime,
    plugin: &PluginRef,
    side: &str,
) -> Result<PluginRecord, ApiError> {
    let (_, record) = runtime
        .plugin_record(&plugin.id, &plugin.version)
        .map_err(|_| ApiError::unavailable("plugins_unavailable").retryable(false))?;
    let record = record.ok_or_else(|| {
        invalid("plugin_not_found", "/plugin").message(format!(
            "未安装插件 {}；请先安装并启用对应连接器。",
            plugin.key()
        ))
    })?;
    if !record.enabled {
        return Err(invalid("plugin_disabled", "/plugin").message(format!(
            "插件 {} 已停用；启用后才能保存或测试连接。",
            plugin.key()
        )));
    }
    let valid = if side == "source" {
        record.manifest.process_source() || record.manifest.native_source()
    } else {
        record.manifest.process_sink() || record.manifest.native_sink()
    };
    if !valid {
        return Err(invalid("plugin_side_mismatch", "/plugin").message(format!(
            "插件 {} 不是{}插件，不能用于该方向的连接。",
            plugin.key(),
            if side == "source" {
                "数据源"
            } else {
                "写入目标"
            }
        )));
    }
    Ok(record)
}

fn eligible_workers(runtime: &Runtime, plugin: &PluginRef) -> Vec<Value> {
    node_items(runtime)
        .into_iter()
        .filter(|item| {
            if item["online"].as_bool() == Some(false) || item["status"].as_str() == Some("offline")
            {
                return false;
            }
            item.pointer("/resources/plugins")
                .and_then(Value::as_array)
                .is_some_and(|plugins| {
                    plugins.iter().any(|candidate| {
                        candidate["id"].as_str() == Some(plugin.id.as_str())
                            && candidate["version"].as_str() == Some(plugin.version.as_str())
                    })
                })
        })
        .map(|item| {
            json!({
                "id": item["id"],
                "session": item.get("session").cloned().unwrap_or(Value::Null),
                "lastSeenAtMs": item.get("lastSeenAtMs").cloned().unwrap_or(Value::Null),
            })
        })
        .collect()
}

fn load_syncs(store: &Store) -> Result<Vec<Value>, ApiError> {
    Ok(store
        .sync_records()
        .map_err(|_| store_error())?
        .into_iter()
        .map(|(value, _)| value)
        .collect())
}

fn sync_reference_bindings(sync: &Value) -> Vec<(&'static str, &str, u64)> {
    let mut out = Vec::new();
    for side in ["source", "target"] {
        if let Some(binding) = sync.pointer(&format!("/connections/{side}"))
            && let Some(id) = binding["id"].as_str()
        {
            out.push((side, id, binding["revision"].as_u64().unwrap_or(0)));
        }
    }
    out
}

fn sync_reference_entries(syncs: &[Value], id: &str, current_revision: u64) -> ConnectionRefs {
    let mut items = Vec::new();
    let mut total = 0usize;
    for sync in syncs {
        for (side, bound_id, bound_revision) in sync_reference_bindings(sync) {
            if bound_id != id {
                continue;
            }
            total += 1;
            if items.len() >= MAX_REFERENCE_ITEMS {
                continue;
            }
            let plugin = sync
                .pointer(&format!("/{side}/plugin"))
                .cloned()
                .unwrap_or(Value::Null);
            let history = sync["history"].as_array();
            let last_job = sync
                .pointer("/progress/activeJobId")
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
                .or_else(|| {
                    history.and_then(|history| {
                        history
                            .iter()
                            .rev()
                            .find_map(|entry| entry["jobId"].as_str())
                    })
                })
                .map(str::to_owned);
            items.push(json!({
                "syncId": sync["id"],
                "name": sync["name"],
                "status": sync["status"],
                "role": side,
                "plugin": plugin,
                "table": sync.get("table").cloned().unwrap_or(Value::Null),
                "group": sync.get("groupTables").is_some_and(|value| !value.is_null()),
                "groupParent": sync.get("groupParent").cloned().unwrap_or(Value::Null),
                "workerId": sync.get("workerId").cloned().unwrap_or(Value::Null),
                "connectionRevision": bound_revision,
                "currentRevision": current_revision,
                "stale": bound_revision != current_revision,
                "lastJobId": last_job,
                "updatedAtMs": sync.get("updatedAtMs").cloned().unwrap_or(Value::Null),
            }));
        }
    }
    items.sort_by(|left, right| {
        right["updatedAtMs"]
            .as_i64()
            .unwrap_or(0)
            .cmp(&left["updatedAtMs"].as_i64().unwrap_or(0))
            .then_with(|| {
                left["syncId"]
                    .as_str()
                    .unwrap_or("")
                    .cmp(right["syncId"].as_str().unwrap_or(""))
            })
    });
    ConnectionRefs {
        truncated: total > items.len(),
        total,
        items,
    }
}

fn references_for(
    store: &Store,
    id: &str,
    current_revision: u64,
) -> Result<ConnectionRefs, ApiError> {
    let syncs = load_syncs(store)?;
    Ok(sync_reference_entries(&syncs, id, current_revision))
}

fn role_actions(caller: &Caller) -> Value {
    let save = matches!(caller.role, CallerRole::Admin | CallerRole::Operator);
    let admin = caller.role == CallerRole::Admin;
    json!({
        "save": save,
        "test": save,
        "rotate": admin,
        "delete": admin,
    })
}

fn record_json(record: &ConnectionRecord) -> Value {
    serde_json::to_value(record).unwrap_or_else(|_| json!({}))
}

fn related_workers(
    record: &ConnectionRecord,
    references: &[Value],
    eligible: &[Value],
) -> Vec<Value> {
    let mut map: BTreeMap<String, Map<String, Value>> = BTreeMap::new();
    let entry = |id: &str| -> Map<String, Value> {
        let mut item = Map::new();
        item.insert("id".into(), json!(id));
        item.insert("eligible".into(), json!(false));
        item.insert("lastTest".into(), json!(false));
        item.insert("taskCount".into(), json!(0));
        item
    };
    for worker in eligible {
        if let Some(id) = worker["id"].as_str() {
            let mut item = entry(id);
            item.insert("eligible".into(), json!(true));
            item.insert("online".into(), json!(true));
            map.insert(id.to_owned(), item);
        }
    }
    if let Some(test) = &record.last_test
        && let Some(worker) = &test.worker_id
    {
        let item = map.entry(worker.clone()).or_insert_with(|| entry(worker));
        item.insert("lastTest".into(), json!(true));
    }
    for reference in references {
        if let Some(worker) = reference["workerId"].as_str() {
            let item = map
                .entry(worker.to_owned())
                .or_insert_with(|| entry(worker));
            let count = item["taskCount"].as_u64().unwrap_or(0) + 1;
            item.insert("taskCount".into(), json!(count));
        }
    }
    map.into_values().map(Value::Object).collect()
}

fn detail_value(
    runtime: &Runtime,
    store: &Store,
    settings: &Settings,
    caller: &Caller,
    record: &ConnectionRecord,
) -> Result<Value, ApiError> {
    let references = references_for(store, &record.id, record.revision)?;
    let eligible = eligible_workers(runtime, &record.plugin);
    let mut value = record_json(record);
    value["vaultConfigured"] = json!(settings.vault_configured());
    value["actions"] = role_actions(caller);
    value["referenceCount"] = json!(references.total);
    value["references"] = json!(references.items);
    value["referencesTruncated"] = json!(references.truncated);
    value["eligibleWorkers"] = json!(eligible);
    value["relatedWorkers"] = json!(related_workers(record, &references.items, &eligible));
    Ok(value)
}

fn list_value(
    settings: &Settings,
    caller: &Caller,
    record: &ConnectionRecord,
    reference_count: usize,
) -> Value {
    let mut value = record_json(record);
    value["vaultConfigured"] = json!(settings.vault_configured());
    value["actions"] = role_actions(caller);
    value["referenceCount"] = json!(reference_count);
    value
}

fn sanitize_text(text: &str, max_chars: usize) -> String {
    text.chars()
        .map(|character| {
            if character.is_control() {
                ' '
            } else {
                character
            }
        })
        .take(max_chars)
        .collect()
}

fn sanitize_string(value: &Value, max_chars: usize) -> Option<String> {
    value.as_str().map(|text| sanitize_text(text, max_chars))
}

fn summarize_source(result: &Value) -> (Value, Option<String>) {
    let mut summary = Map::new();
    let mut text = String::from("连接测试通过");
    if let Some(schema) = result["schema"].as_array() {
        summary.insert("schemaCount".into(), json!(schema.len()));
        let columns: Vec<Value> = schema
            .iter()
            .take(64)
            .map(|column| {
                json!({
                    "name": sanitize_string(&column["name"], 128),
                    "type": sanitize_string(&column["type"], 32),
                    "nullable": column["nullable"].as_bool(),
                    "primary": column["primary"].as_bool(),
                })
            })
            .collect();
        summary.insert("columns".into(), Value::Array(columns));
        text = format!("连接成功：读取到 {} 个字段", schema.len());
    }
    if let Some(tables) = result["tables"].as_array() {
        summary.insert("tableCount".into(), json!(tables.len()));
        let names: Vec<Value> = tables
            .iter()
            .take(20)
            .map(|table| {
                let name = table["name"]
                    .as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| {
                        table
                            .as_str()
                            .map(str::to_owned)
                            .unwrap_or_else(|| "?".into())
                    });
                json!(sanitize_text(&name, 128))
            })
            .collect();
        summary.insert("tables".into(), Value::Array(names));
        text = format!("连接成功：发现 {} 张表", tables.len());
    }
    if let Some(preflight) = result["preflight"].as_object() {
        let mut safe = Map::new();
        for key in [
            "version",
            "format",
            "rowImage",
            "rowMetadata",
            "checksum",
            "retentionSeconds",
        ] {
            if let Some(value) = preflight.get(key) {
                safe.insert(
                    key.into(),
                    if value.is_string() {
                        json!(sanitize_string(value, 128))
                    } else {
                        value.clone()
                    },
                );
            }
        }
        summary.insert("preflight".into(), Value::Object(safe));
        if text == "连接测试通过" {
            text = "连接成功：已返回源端预检信息".into();
        }
    }
    if let Some(table) = result
        .get("table")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
    {
        summary.insert("table".into(), json!(sanitize_text(table, 128)));
    }
    (Value::Object(summary), Some(text))
}

fn summarize_sink(result: &Value) -> (Value, Option<String>) {
    let mut summary = Map::new();
    let mut text = String::from("连接测试通过");
    let connected = result
        .pointer("/sink/connected")
        .or_else(|| result.get("connected"))
        .and_then(Value::as_bool);
    if let Some(sink) = result["sink"].as_object() {
        let mut safe = Map::new();
        for key in [
            "connected",
            "tableExists",
            "schemaStatus",
            "serverVersion",
            "table",
        ] {
            if let Some(value) = sink.get(key) {
                safe.insert(
                    key.into(),
                    if value.is_string() {
                        json!(sanitize_string(value, 128))
                    } else {
                        value.clone()
                    },
                );
            }
        }
        if let Some(columns) = sink.get("columns").and_then(Value::as_array) {
            safe.insert("columnCount".into(), json!(columns.len()));
        }
        if let Some(output) = sink.get("output").and_then(Value::as_object) {
            let mut safe_output = Map::new();
            for key in ["level", "mappingMode"] {
                if let Some(value) = output.get(key) {
                    safe_output.insert(key.into(), json!(sanitize_string(value, 64)));
                }
            }
            safe.insert("output".into(), Value::Object(safe_output));
        }
        summary.insert("sink".into(), Value::Object(safe));
        let table_exists = sink.get("tableExists").and_then(Value::as_bool);
        text = match (connected, table_exists) {
            (Some(false), _) => "写入目标连接失败：返回未连接".into(),
            (_, Some(true)) => "写入目标连接成功：目标表存在".into(),
            (_, Some(false)) => "写入目标连接成功：目标表不存在".into(),
            _ => "写入目标连接成功".into(),
        };
    } else if let Some(value) = connected {
        summary.insert("connected".into(), json!(value));
        if let Some(server) = result.get("serverVersion").and_then(Value::as_str) {
            summary.insert("serverVersion".into(), json!(sanitize_text(server, 64)));
        }
        if !value {
            text = "连接测试失败：返回未连接".into();
        }
    }
    // Some test plugins return a top-level `ok` boolean instead of `connected`.
    if let Some(ok) = result.get("ok").and_then(Value::as_bool) {
        summary.insert("ok".into(), json!(ok));
        if !ok && connected.is_none() {
            text = "连接测试失败：返回 ok=false".into();
        }
    }
    (Value::Object(summary), Some(text))
}

fn summarize_result(operation: &str, result: &Value) -> (Value, Option<String>) {
    if operation == "test" {
        summarize_sink(result)
    } else {
        summarize_source(result)
    }
}

fn result_connected(result: &Value) -> bool {
    let direct = result
        .pointer("/sink/connected")
        .or_else(|| result.get("connected"))
        .and_then(Value::as_bool);
    let ok = result.get("ok").and_then(Value::as_bool);
    direct != Some(false) && ok != Some(false)
}

fn config_error_path(path: &str) -> Option<String> {
    if path.starts_with("/config") && path.len() <= 128 {
        Some(path.to_owned())
    } else {
        None
    }
}

fn finalize_test(record: &mut ConnectionRecord, job: &Value, now: u64) -> bool {
    let state = job["state"].as_str().unwrap_or_default();
    if !matches!(state, "Completed" | "Failed" | "Cancelled") {
        return false;
    }
    let Some(test) = record.last_test.as_mut() else {
        return false;
    };
    if test.state != "pending" {
        return false;
    }
    if test.job_id != job["job_id"].as_str().unwrap_or_default() {
        return false;
    }
    let assigned = job["assignments"]
        .as_array()
        .and_then(|assignments| assignments.first())
        .and_then(|assignment| assignment["worker"].as_str())
        .map(str::to_owned);
    if let Some(worker) = assigned {
        test.worker_id = Some(worker);
    }
    test.tested_at_ms = Some(now);
    test.duration_ms = Some(now.saturating_sub(test.started_at_ms));
    match state {
        "Completed" => {
            let result = &job["result"];
            if result_connected(result) {
                let (summary, text) = summarize_result(&test.operation, result);
                test.state = "ok".into();
                test.result = Some(summary);
                test.summary = text;
                test.error = None;
            } else {
                test.state = "error".into();
                test.result = None;
                test.summary = None;
                test.error = Some(TestError {
                    code: "connection_not_ready".into(),
                    path: None,
                    message: Some(
                        "连接测试作业完成，但插件返回未连接状态；请检查配置与目标端。".into(),
                    ),
                });
            }
        }
        "Cancelled" => {
            test.state = "error".into();
            test.result = None;
            test.summary = None;
            test.error = Some(TestError {
                code: "test_cancelled".into(),
                path: None,
                message: Some("连接测试作业已取消。".into()),
            });
        }
        _ => {
            let error = &job["error"];
            test.state = "error".into();
            test.result = None;
            test.summary = None;
            test.error = Some(TestError {
                code: sanitize_text(error["code"].as_str().unwrap_or("test_failed"), 64),
                path: error["path"].as_str().and_then(config_error_path),
                message: Some(sanitize_text(
                    error["message"]
                        .as_str()
                        .unwrap_or("连接测试作业失败；请检查配置与 Worker 日志后重试。"),
                    400,
                )),
            });
        }
    }
    true
}

fn job_status(runtime: &Runtime, job_id: &str) -> Option<Value> {
    match runtime.execute(Command::Status(job_id.to_owned())) {
        Ok(value) if value["event"] == "job" => Some(value),
        _ => None,
    }
}

fn refresh_pending(runtime: &Runtime, store: &Store, record: &mut ConnectionRecord) {
    let pending_job = record
        .last_test
        .as_ref()
        .filter(|test| test.state == "pending")
        .map(|test| test.job_id.clone());
    let Some(job_id) = pending_job else {
        return;
    };
    let Some(job) = job_status(runtime, &job_id) else {
        return;
    };
    if finalize_test(record, &job, unix_ms()) {
        let _ = store_record(store, record);
    }
}

/// Public list projection used by `resources.list connection`. Only the
/// Coordinator owns connections; Workers see an empty page.
pub(crate) fn list(
    runtime: &Runtime,
    store: &Store,
    settings: &Settings,
    caller: &Caller,
    filter: &BTreeMap<String, String>,
) -> Result<Vec<Value>, ApiError> {
    if runtime.role != Role::Coordinator {
        return Ok(Vec::new());
    }
    let side = filter.get("side").map(String::as_str);
    if let Some(side) = side
        && !valid_side(side)
    {
        return Err(invalid("invalid_filter", "/filter/side"));
    }
    let query = filter
        .get("q")
        .map(|value| value.trim().to_lowercase())
        .filter(|value| !value.is_empty());
    let mut records = load_all(store).map_err(|_| store_error())?;
    for record in &mut records {
        refresh_pending(runtime, store, record);
    }
    let syncs = load_syncs(store)?;
    let counts: BTreeMap<String, usize> = {
        let mut counts = BTreeMap::new();
        for sync in &syncs {
            for (_, bound_id, _) in sync_reference_bindings(sync) {
                *counts.entry(bound_id.to_owned()).or_insert(0) += 1;
            }
        }
        counts
    };
    records.retain(|record| {
        if let Some(side) = side
            && record.side != side
        {
            return false;
        }
        if let Some(query) = &query {
            let haystack = format!(
                "{} {} {} {} {}",
                record.name,
                record.id,
                record.plugin.key(),
                record.category,
                record.side
            )
            .to_lowercase();
            if !haystack.contains(query) {
                return false;
            }
        }
        true
    });
    let items = records
        .iter()
        .map(|record| {
            list_value(
                settings,
                caller,
                record,
                counts.get(&record.id).copied().unwrap_or(0),
            )
        })
        .collect();
    Ok(items)
}

/// Public detail projection used by `resources.get connection`.
pub(crate) fn get(
    runtime: &Runtime,
    store: &Store,
    settings: &Settings,
    caller: &Caller,
    id: &str,
) -> Result<Value, ApiError> {
    if runtime.role != Role::Coordinator {
        return Err(ApiError::failed("resource_not_found"));
    }
    let mut record = load_record(store, id)
        .map_err(|_| store_error())?
        .ok_or_else(|| ApiError::failed("resource_not_found"))?;
    refresh_pending(runtime, store, &mut record);
    detail_value(runtime, store, settings, caller, &record)
}

fn vault_mode_unavailable(settings: &Settings) -> bool {
    !settings.vault_configured()
}

fn restore_vault_secret(
    vault: &mut flowra_security::vault::SecretVault,
    name: &str,
    previous: Option<&SecretValue>,
) {
    if let Some(previous) = previous {
        let _ = vault.set(name, previous.as_bytes());
    } else {
        let _ = vault.remove(name);
    }
}

/// Create or update one connection. Updates require `expectedRevision` and
/// never resurrect a stale editor over another writer's change.
pub(crate) fn save(
    runtime: &Runtime,
    store: &Store,
    settings: &Settings,
    base: &Path,
    caller: &Caller,
    input: &Value,
) -> Result<Value, ApiError> {
    let params: SaveInput = parse(input)?;
    let now = unix_ms();
    let existing = match &params.id {
        Some(id) => {
            if !valid_connection_id(id) {
                return Err(invalid("invalid_connection_id", "/id"));
            }
            load_record(store, id).map_err(|_| store_error())?
        }
        None => None,
    };
    let mut record = match existing {
        Some(record) => {
            if params.expected_revision != Some(record.revision) {
                return Err(conflict(
                    "connection_revision_conflict",
                    "/expectedRevision",
                    "连接已被其他操作修改，请重新读取后再保存；本次未覆盖任何字段。",
                ));
            }
            record
        }
        None => {
            if params.expected_revision.unwrap_or(0) != 0 {
                return Err(ApiError::failed("connection_not_found"));
            }
            let id = match &params.id {
                Some(id) => id.clone(),
                None => new_connection_id(store)?,
            };
            ConnectionRecord::new(&id, &caller.identity, now)
        }
    };
    let is_update = record.revision > 0;
    let old = record.clone();

    if let Some(name) = &params.name {
        let name = validate_name(name)?;
        if record.id.is_empty() {
            return Err(invalid("invalid_connection_id", "/id"));
        }
        if load_all(store)
            .map_err(|_| store_error())?
            .iter()
            .any(|other| {
                other.id != record.id && other.name.trim().to_lowercase() == name.to_lowercase()
            })
        {
            return Err(conflict(
                "connection_name_conflict",
                "/name",
                "已有同名连接，请使用不同名称以便在任务中区分。",
            ));
        }
        record.name = name;
    } else if !is_update {
        return Err(required("/name"));
    }
    if let Some(side) = &params.side {
        if !valid_side(side) {
            return Err(invalid("invalid_side", "/side").message("连接方向必须是 source 或 sink。"));
        }
        if is_update && old.side != *side {
            return Err(conflict(
                "connection_side_immutable",
                "/side",
                "连接方向保存后不可更改；请新建对应方向的连接。",
            ));
        }
        record.side = side.clone();
    } else if !is_update {
        return Err(required("/side"));
    }
    if let Some(plugin) = &params.plugin {
        if !crate::plugin::valid_plugin_id(&plugin.id) {
            return Err(invalid("invalid_plugin_id", "/plugin/id"));
        }
        if !crate::plugin::valid_version(&plugin.version) {
            return Err(invalid("invalid_version", "/plugin/version"));
        }
        let installed = plugin_for_side(runtime, plugin, &record.side)?;
        record.plugin = plugin.clone();
        record.category = sanitize_text(&installed.manifest.category, 64);
    } else if !is_update {
        return Err(required("/plugin"));
    }
    if let Some(config) = &params.config {
        validate_config(config, "/config")?;
        record.config = config.clone();
    } else if !is_update {
        record.config = empty_object();
    }

    // Validate any configured plugin still matches the chosen side before
    // touching credential state or writing the record.
    plugin_for_side(runtime, &record.plugin, &record.side)?;

    let mut secret_written: Option<(String, Option<SecretValue>)> = None;
    let mut remove_secret: Option<String> = None;
    let mut credential_changed = false;
    match params.credential {
        None => {
            if !is_update {
                record.credential = CredentialRef::none();
            }
        }
        Some(input) => {
            let old_credential = old.credential.clone();
            let new_credential = match input.mode.as_str() {
                "none" => {
                    if input.alias.is_some() || input.secret.is_some() {
                        return Err(invalid("unexpected_credential_field", "/credential")
                            .message("none 模式不接受 alias 或 secret。"));
                    }
                    if old_credential.mode == "vault"
                        && let Some(reference) = &old_credential.reference
                    {
                        remove_secret = Some(reference.clone());
                    }
                    CredentialRef::none()
                }
                "worker-alias" => {
                    if input.secret.is_some() {
                        return Err(invalid("worker_alias_secret_forbidden", "/credential/secret")
                            .message("Worker 私有别名模式不在 Coordinator 保存密钥；密钥只保存在 Worker 受控文件中。"));
                    }
                    let alias = input.alias.ok_or_else(|| required("/credential/alias"))?;
                    if !valid_alias(&alias) {
                        return Err(invalid("invalid_alias", "/credential/alias").message(
                            "Worker 私有别名需为 1–64 个 ASCII 标识符字符（字母、数字、._-）。",
                        ));
                    }
                    if old_credential.mode == "vault"
                        && let Some(reference) = &old_credential.reference
                    {
                        remove_secret = Some(reference.clone());
                    }
                    CredentialRef {
                        mode: "worker-alias".into(),
                        reference: Some(alias),
                        version: 0,
                        rotated_at_ms: None,
                    }
                }
                "vault" => {
                    if input.alias.is_some() {
                        return Err(invalid("unexpected_credential_field", "/credential/alias")
                            .message("vault 模式不接受 alias；密钥直接写入管理加密密钥库。"));
                    }
                    if vault_mode_unavailable(settings) {
                        return Err(vault_unavailable());
                    }
                    let name = vault_secret_name(&record.id);
                    let mut vault = settings.open_vault(base).map_err(|_| vault_unavailable())?;
                    match input.secret {
                        Some(secret) => {
                            validate_secret(&secret)?;
                            let previous = vault.get(&name).ok();
                            let metadata = vault.set(&name, secret.as_bytes()).map_err(|_| {
                                ApiError::unavailable("vault_unavailable")
                                    .retryable(false)
                                    .path("/credential")
                                    .message("无法写入管理加密密钥库；旧密钥与连接记录保持不变。")
                            })?;
                            secret_written = Some((name.clone(), previous));
                            CredentialRef {
                                mode: "vault".into(),
                                reference: Some(name),
                                version: metadata.version,
                                rotated_at_ms: Some(now),
                            }
                        }
                        None => {
                            if old_credential.mode != "vault"
                                || old_credential.reference.as_deref() != Some(name.as_str())
                            {
                                return Err(required("/credential/secret"));
                            }
                            // Keep the existing secret; verify it is still present so
                            // the record never claims a reference that vanished.
                            let metadata = vault
                                .list()
                                .into_iter()
                                .find(|item| item.name == name)
                                .ok_or_else(|| {
                                    ApiError::failed("vault_secret_missing")
                                        .path("/credential")
                                    .message("密钥库中找不到该连接的密钥条目；请重新填写密钥并保存。")
                                })?;
                            CredentialRef {
                                mode: "vault".into(),
                                reference: Some(name),
                                version: metadata.version,
                                rotated_at_ms: old_credential.rotated_at_ms,
                            }
                        }
                    }
                }
                _ => {
                    return Err(invalid("invalid_credential_mode", "/credential/mode")
                        .message("凭证模式必须是 none、vault 或 worker-alias。"));
                }
            };
            if new_credential != old_credential {
                credential_changed = true;
            }
            record.credential = new_credential;
        }
    }
    let material_changed = !is_update
        || old.plugin != record.plugin
        || old.config != record.config
        || credential_changed;
    if material_changed {
        record.last_test = None;
    }
    record.revision = if is_update {
        record.revision.saturating_add(1)
    } else {
        1
    };
    record.updated_at_ms = now;
    record.updated_by = caller.identity.clone();
    if let Err(error) = store_record(store, &record) {
        if let Some((name, previous)) = secret_written
            && let Ok(mut vault) = settings.open_vault(base)
        {
            restore_vault_secret(&mut vault, &name, previous.as_ref());
        }
        return Err(match error {
            CONNECTION_STALE_REVISION => conflict(
                "connection_revision_conflict",
                "/expectedRevision",
                "连接已被其他操作修改，请重新读取后再保存；本次未覆盖任何字段。",
            ),
            _ => store_error(),
        });
    }
    if let Some(name) = remove_secret
        && let Ok(mut vault) = settings.open_vault(base)
    {
        let _ = vault.remove(&name);
    }
    detail_value(runtime, store, settings, caller, &record)
}

/// Test a connection by submitting a real read-only plugin probe job to an
/// eligible online Worker. The pending state is persisted before submission;
/// terminal state is finalized from the real job result.
pub(crate) fn test_connection(
    runtime: &Runtime,
    store: &Store,
    settings: &Settings,
    caller: &Caller,
    input: &Value,
) -> Result<Value, ApiError> {
    let params: TestInput = parse(input)?;
    let mut record = load_record(store, &params.id)
        .map_err(|_| store_error())?
        .ok_or_else(|| ApiError::failed("connection_not_found"))?;
    refresh_pending(runtime, store, &mut record);
    plugin_for_side(runtime, &record.plugin, &record.side)?;
    let eligible = eligible_workers(runtime, &record.plugin);
    if eligible.is_empty() {
        return Err(ApiError::unavailable("no_eligible_worker")
            .retryable(true)
            .path("/workerId")
            .message(format!(
                "当前没有在线 Worker 注册并获授权运行插件 {}。请在集群节点确认 Worker 在线，并为其安装/授权该插件后重试。",
                record.plugin.key()
            )));
    }
    let worker_id = match params.worker_id {
        Some(worker) => {
            if !crate::config::valid_id(&worker) {
                return Err(invalid("invalid_worker_id", "/workerId"));
            }
            if !eligible
                .iter()
                .any(|item| item["id"].as_str() == Some(worker.as_str()))
            {
                return Err(ApiError::failed("worker_not_eligible")
                    .retryable(true)
                    .path("/workerId")
                    .message(format!(
                        "Worker {worker} 不在线或未获授权运行插件 {}；请选择合格 Worker 或前往集群节点检查。",
                        record.plugin.key()
                    )));
            }
            worker
        }
        None => eligible[0]["id"]
            .as_str()
            .ok_or_else(|| ApiError::failed("no_eligible_worker"))?
            .to_owned(),
    };
    let operation = if record.side == "source" {
        "discover"
    } else {
        "test"
    };
    let payload = RunPayload {
        operation: Some(operation.to_owned()),
        config: record.config.clone(),
        input: empty_object(),
    };
    let run = runtime
        .prepare_run(&record.plugin.id, &record.plugin.version, &payload)
        .map_err(|mut error| {
            error.path = error.path.or_else(|| Some("/plugin".into()));
            ApiError::from_plugin(error)
        })?;
    let generation = record.test_generation.saturating_add(1);
    record.test_generation = generation;
    let job_id = format!("cp-{}-{generation}", record.id);
    let now = unix_ms();
    record.last_test = Some(TestRecord {
        state: "pending".into(),
        job_id: job_id.clone(),
        worker_id: Some(worker_id.clone()),
        started_at_ms: now,
        operation: operation.to_owned(),
        plugin: Some(record.plugin.clone()),
        ..TestRecord::default()
    });
    store_record(store, &record).map_err(|error| match error {
        CONNECTION_STALE_REVISION => conflict(
            "connection_revision_conflict",
            "/id",
            "连接在测试准备期间被修改，请重新读取后重试。",
        ),
        _ => store_error(),
    })?;
    let submit = Submit {
        id: job_id.clone(),
        units: 1,
        capability: PLUGIN.to_owned(),
        pool: DEFAULT_POOL.to_owned(),
        placement: Placement {
            mode: PlacementMode::Required,
            worker_ids: vec![worker_id.clone()],
            labels: BTreeMap::new(),
        },
        per_unit: UnitResources::default(),
        priority: Priority::default(),
        algorithm: AlgorithmRef::default(),
        timeout_ms: Scheduling::default().timeout_ms,
        plugin: Some(run),
        sync_id: None,
    };
    let response = runtime
        .execute(Command::Submit(submit))
        .map_err(|_| ApiError::failed("runtime_error"))?;
    if response["event"] != "job" {
        let reason = sanitize_text(response["reason"].as_str().unwrap_or("job_rejected"), 64);
        if let Some(test) = record.last_test.as_mut() {
            test.state = "error".into();
            test.tested_at_ms = Some(unix_ms());
            test.duration_ms = Some(unix_ms().saturating_sub(test.started_at_ms));
            test.error = Some(TestError {
                code: "probe_submit_failed".into(),
                path: None,
                message: Some(format!("无法提交连接测试作业：{reason}")),
            });
        }
        let _ = store_record(store, &record);
        return Err(ApiError::unavailable("probe_submit_failed")
            .retryable(true)
            .message(format!("无法提交连接测试作业：{reason}；请稍后重试。")));
    }
    let deadline = Instant::now() + Duration::from_millis(TEST_WAIT_MS);
    loop {
        if let Some(job) = job_status(runtime, &job_id)
            && finalize_test(&mut record, &job, unix_ms())
        {
            let _ = store_record(store, &record);
            break;
        }
        if Instant::now() >= deadline {
            break;
        }
        std::thread::sleep(Duration::from_millis(70));
    }
    detail_value(runtime, store, settings, caller, &record)
}

/// Rotate a vault-backed secret. Only administrators may call this operation
/// (enforced by the operation permission table and `unavailable_reason`).
/// A failed or stale rotation keeps both the previous secret and the previous
/// record revision intact. No response or audit value includes the secret.
pub(crate) fn rotate(
    runtime: &Runtime,
    store: &Store,
    settings: &Settings,
    base: &Path,
    caller: &Caller,
    input: &Value,
) -> Result<Value, ApiError> {
    let params: RotateInput = parse(input)?;
    let mut record = load_record(store, &params.id)
        .map_err(|_| store_error())?
        .ok_or_else(|| ApiError::failed("connection_not_found"))?;
    if params.expected_revision != record.revision {
        return Err(conflict(
            "connection_revision_conflict",
            "/expectedRevision",
            "连接已被其他操作修改，请重新读取后再轮换；旧密钥与连接记录未改变。",
        ));
    }
    if record.credential.mode != "vault" {
        return Err(invalid("credential_not_rotatable", "/credential").message(
            "只有 vault 受控密钥引用可在此轮换；Worker 私有别名由 Worker 管理员轮换，none 模式没有密钥。",
        ));
    }
    let name = record
        .credential
        .reference
        .clone()
        .ok_or_else(|| ApiError::failed("vault_secret_missing").path("/credential"))?;
    validate_secret(&params.secret)?;
    if vault_mode_unavailable(settings) {
        return Err(vault_unavailable());
    }
    let mut vault = settings.open_vault(base).map_err(|_| vault_unavailable())?;
    let previous = vault.get(&name).map_err(|_| {
        ApiError::failed("vault_secret_missing")
            .path("/credential")
            .message("密钥库中找不到该连接的旧密钥；未执行轮换。")
    })?;
    let metadata = vault.set(&name, params.secret.as_bytes()).map_err(|_| {
        ApiError::unavailable("vault_unavailable")
            .retryable(false)
            .path("/credential")
            .message("无法写入管理加密密钥库；旧密钥与连接记录保持不变。")
    })?;
    let now = unix_ms();
    record.credential.version = metadata.version;
    record.credential.rotated_at_ms = Some(now);
    record.revision = record.revision.saturating_add(1);
    record.updated_at_ms = now;
    record.updated_by = caller.identity.clone();
    record.last_test = None;
    if let Err(error) = store_record(store, &record) {
        restore_vault_secret(&mut vault, &name, Some(&previous));
        return Err(match error {
            CONNECTION_STALE_REVISION => conflict(
                "connection_revision_conflict",
                "/expectedRevision",
                "连接在轮换期间被修改；已恢复旧密钥与旧修订，请重新读取后重试。",
            ),
            _ => store_error(),
        });
    }
    detail_value(runtime, store, settings, caller, &record)
}

/// Delete an unreferenced connection and its vault entry. Any sync record that
/// still pins this connection (including group members and retired records)
/// blocks deletion with `connection_in_use`.
pub(crate) fn delete(
    store: &Store,
    settings: &Settings,
    base: &Path,
    input: &Value,
) -> Result<Value, ApiError> {
    let params: DeleteInput = parse(input)?;
    let record = load_record(store, &params.id)
        .map_err(|_| store_error())?
        .ok_or_else(|| ApiError::failed("connection_not_found"))?;
    if params.expected_revision != record.revision {
        return Err(conflict(
            "connection_revision_conflict",
            "/expectedRevision",
            &format!(
                "连接已被其他操作修改，请重新读取后再删除；未删除任何数据（期望修订 {}，当前修订 {}）。",
                params.expected_revision, record.revision
            ),
        ));
    }
    let references = references_for(store, &record.id, record.revision)?;
    if references.total > 0 {
        return Err(conflict(
            "connection_in_use",
            "/id",
            &format!(
                "该连接仍被 {} 处任务引用，不能删除；请先调整或删除引用任务。",
                references.total
            ),
        ));
    }
    store
        .delete_connection_record(&record.id, record.storage_revision.get())
        .map_err(|error| match error {
            CONNECTION_STALE_REVISION => conflict(
                "connection_revision_conflict",
                "/expectedRevision",
                "连接已被其他操作修改，请重新读取后再删除；未删除任何数据。",
            ),
            _ => store_error(),
        })?;
    let mut credential_removed = false;
    if record.credential.mode == "vault"
        && let Some(name) = &record.credential.reference
        && let Ok(mut vault) = settings.open_vault(base)
    {
        credential_removed = vault.remove(name).is_ok();
    }
    Ok(json!({
        "id": record.id,
        "deleted": true,
        "credentialRemoved": credential_removed,
        "references": references.items,
    }))
}

/// Dry-run preview for `connections.rotate`; never echoes the new or old key.
pub(crate) fn preview_rotate(
    store: &Store,
    settings: &Settings,
    input: &Value,
) -> Result<Value, ApiError> {
    let params: RotateInput = parse(input)?;
    let record = load_record(store, &params.id)
        .map_err(|_| store_error())?
        .ok_or_else(|| ApiError::failed("connection_not_found"))?;
    if params.expected_revision != record.revision {
        return Err(conflict(
            "connection_revision_conflict",
            "/expectedRevision",
            "连接已被其他操作修改，请重新读取后再轮换。",
        ));
    }
    if record.credential.mode != "vault" {
        return Err(invalid("credential_not_rotatable", "/credential").message(
            "只有 vault 受控密钥引用可在此轮换；Worker 私有别名由 Worker 管理员轮换，none 模式没有密钥。",
        ));
    }
    validate_secret(&params.secret)?;
    if vault_mode_unavailable(settings) {
        return Err(vault_unavailable());
    }
    Ok(json!({
        "id": record.id,
        "name": record.name,
        "side": record.side,
        "revision": record.revision,
        "nextRevision": record.revision.saturating_add(1),
        "credential": {
            "mode": record.credential.mode,
            "ref": record.credential.reference,
            "currentVersion": record.credential.version,
            "nextVersion": record.credential.version.saturating_add(1),
        },
        "effect": "替换管理加密密钥库中的密钥条目并递增连接修订；旧密钥立即失效，连接上的最近测试结果需重新测试。密钥值不会出现在预览、响应、审计或日志中。",
    }))
}

/// Dry-run preview for `connections.delete`; in-use connections are rejected
/// here as well as on the real delete so the UI can show references first.
pub(crate) fn preview_delete(store: &Store, input: &Value) -> Result<Value, ApiError> {
    let params: DeleteInput = parse(input)?;
    let record = load_record(store, &params.id)
        .map_err(|_| store_error())?
        .ok_or_else(|| ApiError::failed("connection_not_found"))?;
    if params.expected_revision != record.revision {
        return Err(conflict(
            "connection_revision_conflict",
            "/expectedRevision",
            "连接已被其他操作修改，请重新读取后再删除。",
        ));
    }
    let references = references_for(store, &record.id, record.revision)?;
    if references.total > 0 {
        return Err(conflict(
            "connection_in_use",
            "/id",
            &format!(
                "该连接仍被 {} 处任务引用，不能删除；请先调整或删除引用任务。",
                references.total
            ),
        ));
    }
    Ok(json!({
        "id": record.id,
        "name": record.name,
        "side": record.side,
        "revision": record.revision,
        "inUse": false,
        "references": references.items,
        "credentialMode": record.credential.mode,
        "effect": "删除连接记录；如为 vault 模式还会移除管理加密密钥库中的对应密钥条目。已固定引用该连接配置的历史任务仍保留其配置副本。",
        "reversible": false,
    }))
}

/// Resolve a connection for a sync task. Returns the plugin JSON, a merged
/// non-sensitive config object and the connection revision pinned by the task.
pub(crate) fn resolve_for_sync(
    store: &Store,
    id: &str,
    expected_side: &str,
) -> Result<(Value, Value, u64), ApiError> {
    let record = load_record(store, id)
        .map_err(|_| store_error())?
        .ok_or_else(|| ApiError::failed("connection_not_found"))?;
    if record.side != expected_side {
        return Err(invalid("connection_side_mismatch", "").message(format!(
            "连接 {} 的方向是 {}，不能用于 {}。",
            record.id, record.side, expected_side
        )));
    }
    Ok((
        serde_json::to_value(&record.plugin).unwrap_or_else(|_| json!({})),
        record.config,
        record.revision,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_validation_rejects_secret_fields_and_values() {
        let mut budget = MAX_CONFIG_ENTRIES;
        let error = validate_config_value(
            &json!({"host": "db.internal", "password": "plain"}),
            "/config",
            0,
            &mut budget,
        )
        .unwrap_err();
        assert_eq!(error.code, "sensitive_field_rejected");
        assert_eq!(error.path.as_deref(), Some("/config/password"));
        let mut budget = MAX_CONFIG_ENTRIES;
        let error = validate_config_value(
            &json!({"dsn": "postgres://user:pw@db.internal/app"}),
            "/config",
            0,
            &mut budget,
        )
        .unwrap_err();
        assert_eq!(error.code, "sensitive_value_rejected");
        let mut budget = MAX_CONFIG_ENTRIES;
        assert!(
            validate_config_value(
                &json!({"host": "db.internal", "port": 5432, "tls": {"serverName": "db.internal"}}),
                "/config",
                0,
                &mut budget,
            )
            .is_ok()
        );
    }

    #[test]
    fn reference_entries_are_bounded_and_mark_stale_revisions() {
        let syncs = vec![
            json!({
                "id": "orders", "name": "订单同步", "status": "draft", "table": "orders",
                "workerId": "worker-a", "updatedAtMs": 20,
                "connections": {"source": {"id": "conn-1", "revision": 1}},
                "history": [{"jobId": "job-1"}],
                "progress": {"activeJobId": "job-2"}
            }),
            json!({
                "id": "invoices", "name": "发票同步", "status": "running", "table": "invoices",
                "updatedAtMs": 10,
                "connections": {"target": {"id": "conn-1", "revision": 2}}
            }),
        ];
        let refs = sync_reference_entries(&syncs, "conn-1", 3);
        assert_eq!(refs.total, 2);
        assert_eq!(refs.items.len(), 2);
        assert_eq!(refs.items[0]["syncId"], "orders");
        assert_eq!(refs.items[0]["role"], "source");
        assert_eq!(refs.items[0]["lastJobId"], "job-2");
        assert_eq!(refs.items[0]["stale"], true);
        assert_eq!(refs.items[1]["role"], "target");
        assert_eq!(refs.items[1]["connectionRevision"], 2);
        assert!(refs.items.iter().all(|item| item.get("secret").is_none()));
    }

    #[test]
    fn finalize_test_records_real_worker_and_never_copies_secret_fields() {
        let mut record = ConnectionRecord::new("conn-a", "admin", 1);
        record.name = "orders".into();
        record.side = "source".into();
        record.plugin = PluginRef {
            id: "org.flowra.test.t05-source".into(),
            version: "0.1.0".into(),
        };
        record.config = json!({"host": "db.internal"});
        record.credential = CredentialRef {
            mode: "vault".into(),
            reference: Some("connection.conn-a".into()),
            version: 2,
            rotated_at_ms: Some(5),
        };
        record.last_test = Some(TestRecord {
            state: "pending".into(),
            job_id: "cp-conn-a-1".into(),
            worker_id: Some("worker-a".into()),
            started_at_ms: 100,
            operation: "discover".into(),
            plugin: Some(record.plugin.clone()),
            ..TestRecord::default()
        });
        let job = json!({
            "event": "job", "job_id": "cp-conn-a-1", "state": "Completed",
            "assignments": [{"unit": 0, "worker": "worker-b", "stage": "Running"}],
            "result": {
                "schema": [{"name": "id", "type": "integer", "nullable": false, "primary": true}],
                "preflight": {"version": "8.0.0", "format": "ROW", "secret": "should-not-leak"}
            }
        });
        assert!(finalize_test(&mut record, &job, 180));
        let test = record.last_test.as_ref().unwrap();
        assert_eq!(test.state, "ok");
        assert_eq!(test.worker_id.as_deref(), Some("worker-b"));
        assert_eq!(test.tested_at_ms, Some(180));
        assert_eq!(test.duration_ms, Some(80));
        let encoded = serde_json::to_string(&record).unwrap();
        assert!(!encoded.contains("should-not-leak"));
        assert!(!encoded.contains("private"));
        assert!(!encoded.contains("\"secret\""));
        assert!(encoded.contains("connection.conn-a"));
    }

    #[test]
    fn failed_probe_records_structured_error_and_keeps_worker() {
        let mut record = ConnectionRecord::new("conn-b", "admin", 1);
        record.last_test = Some(TestRecord {
            state: "pending".into(),
            job_id: "cp-conn-b-1".into(),
            worker_id: Some("worker-a".into()),
            started_at_ms: 200,
            operation: "test".into(),
            ..TestRecord::default()
        });
        let job = json!({
            "event": "job", "job_id": "cp-conn-b-1", "state": "Failed",
            "assignments": [{"worker": "worker-a", "stage": "Running"}],
            "error": {"code": "fixture_test_failed", "path": "/config/rows", "message": "模拟测试失败"}
        });
        assert!(finalize_test(&mut record, &job, 260));
        let test = record.last_test.as_ref().unwrap();
        assert_eq!(test.state, "error");
        let error = test.error.as_ref().unwrap();
        assert_eq!(error.code, "fixture_test_failed");
        assert_eq!(error.path.as_deref(), Some("/config/rows"));
        assert_eq!(test.worker_id.as_deref(), Some("worker-a"));
    }

    #[test]
    fn pending_probe_does_not_finalize_on_non_terminal_state() {
        let mut record = ConnectionRecord::new("conn-c", "admin", 1);
        record.last_test = Some(TestRecord {
            state: "pending".into(),
            job_id: "cp-conn-c-1".into(),
            started_at_ms: 300,
            ..TestRecord::default()
        });
        let job =
            json!({"event": "job", "job_id": "cp-conn-c-1", "state": "Running", "assignments": []});
        assert!(!finalize_test(&mut record, &job, 350));
        assert_eq!(record.last_test.as_ref().unwrap().state, "pending");
    }

    #[test]
    fn vault_credential_mode_is_reported_unavailable_without_vault_configuration() {
        let settings: Settings = serde_json::from_value(json!({
            "address": "127.0.0.1:0",
            "identities": {"admin": {"role": "admin", "tokenFile": "admin.token"}}
        }))
        .unwrap();
        assert!(!settings.vault_configured());
        assert!(vault_mode_unavailable(&settings));
        assert_eq!(vault_unavailable().code, "vault_unavailable");
        assert_eq!(vault_unavailable().kind, "unavailable");
    }

    #[test]
    fn connection_ids_and_aliases_are_bounded() {
        assert!(valid_connection_id("conn-1a2b3c4d"));
        assert!(valid_connection_id("orders_source"));
        assert!(!valid_connection_id(""));
        assert!(!valid_connection_id("../escape"));
        assert!(!valid_connection_id("has space"));
        assert!(valid_alias("worker.a_orders"));
        assert!(!valid_alias("worker.a:orders"));
        assert!(!valid_alias("bad alias"));
        assert!(!valid_alias(""));
    }
}
