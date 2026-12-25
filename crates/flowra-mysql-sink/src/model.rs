//! Pure validation and schema-policy types shared by the native entry and
//! library tests.

use flowra_plugin_sdk::PluginError;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::at;

/// Non-secret Worker context injected only for a managed sync target call.
pub const SYNC_FENCE_ENV: &str = "FLOWRA_NATIVE_SYNC_FENCE";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TargetFence {
    pub sync_id: String,
    pub generation: u64,
    pub attempt: u64,
}

impl TargetFence {
    pub fn parse(value: &Value) -> Result<Self, PluginError> {
        let fence: Self = serde_json::from_value(value.clone())
            .map_err(|_| at("invalid_sync_fence", "/fence"))?;
        let valid_sync_id = (1..=64).contains(&fence.sync_id.len())
            && fence
                .sync_id
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'));
        if !valid_sync_id || fence.generation == 0 || fence.attempt == 0 {
            return Err(at("invalid_sync_fence", "/fence"));
        }
        Ok(fence)
    }

    pub fn from_env() -> Result<Option<Self>, PluginError> {
        let Some(raw) = std::env::var_os(SYNC_FENCE_ENV) else {
            return Ok(None);
        };
        let text = raw
            .to_str()
            .ok_or_else(|| at("invalid_sync_fence", "/fence"))?;
        let value: Value =
            serde_json::from_str(text).map_err(|_| at("invalid_sync_fence", "/fence"))?;
        Self::parse(&value).map(Some)
    }

    /// Target fences are ordered lexicographically by sync generation and
    /// monotonic submission attempt.
    pub fn is_newer_than(&self, current_generation: u64, current_attempt: u64) -> bool {
        (self.generation, self.attempt) > (current_generation, current_attempt)
    }
}

pub fn output() -> Value {
    json!({"level": "end_to_end_exactly_once", "scope": "single_table_batch"})
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SchemaPolicy {
    Block,
    Additive,
}

impl SchemaPolicy {
    pub fn from_config(config: &Value) -> Result<Self, PluginError> {
        match config.get("schema_policy") {
            None => Ok(Self::Block),
            Some(Value::String(value)) if value == "block" => Ok(Self::Block),
            Some(Value::String(value)) if value == "additive" => Ok(Self::Additive),
            Some(_) => Err(at("invalid_schema_policy", "/config/schema_policy")),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Block => "block",
            Self::Additive => "additive",
        }
    }
}

pub fn validate_batch_handle(input: &Value) -> Result<String, PluginError> {
    let Some(object) = input.as_object() else {
        return Err(at("invalid_batch_handle", "/input/batch"));
    };
    if object.len() != 1 {
        return Err(at("invalid_batch_handle", "/input/batch"));
    }
    let Some(batch) = object.get("batch").and_then(Value::as_str) else {
        return Err(at("invalid_batch_handle", "/input/batch"));
    };
    if batch.len() != 32
        || !batch
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(at("invalid_batch_handle", "/input/batch"));
    }
    Ok(batch.to_owned())
}

pub fn validate_test_input(input: &Value) -> Result<Option<String>, PluginError> {
    let Some(object) = input.as_object() else {
        return Err(at("invalid_input", "/input"));
    };
    if object.keys().any(|key| key != "table") {
        return Err(at("invalid_input", "/input"));
    }
    let Some(table) = object.get("table") else {
        return Ok(None);
    };
    let Some(table) = table.as_str() else {
        return Err(at("invalid_input", "/input/table"));
    };
    if !valid_identifier(table) {
        return Err(at("invalid_identifier", "/config/profile"));
    }
    Ok(Some(table.to_owned()))
}

pub(crate) fn valid_identifier(name: &str) -> bool {
    (1..=64).contains(&name.len())
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'$'))
}

pub(crate) fn quote_identifier(name: &str) -> Result<String, PluginError> {
    if valid_identifier(name) {
        Ok(format!("`{name}`"))
    } else {
        Err(at("invalid_identifier", "/config/profile"))
    }
}

pub(crate) fn is_ledger_table(table: &str) -> bool {
    matches!(
        table,
        crate::STATE_TABLE | crate::BATCH_TABLE | crate::SCHEMA_TABLE | crate::FENCE_TABLE
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schema_policy_defaults_to_block_and_rejects_unknown_values() {
        assert_eq!(
            SchemaPolicy::from_config(&json!({})).unwrap(),
            SchemaPolicy::Block
        );
        assert_eq!(
            SchemaPolicy::from_config(&json!({"schema_policy": "additive"})).unwrap(),
            SchemaPolicy::Additive
        );
        for invalid in [
            json!({"schema_policy": "widen"}),
            json!({"schema_policy": 1}),
            json!({"schema_policy": null}),
        ] {
            let error = SchemaPolicy::from_config(&invalid).unwrap_err();
            assert_eq!(error.code, "invalid_schema_policy");
            assert_eq!(error.path.as_deref(), Some("/config/schema_policy"));
        }
    }

    #[test]
    fn batch_handle_requires_exactly_one_lowercase_32_hex_field() {
        let valid = "0123456789abcdef0123456789abcdef";
        assert_eq!(
            validate_batch_handle(&json!({"batch": valid})).unwrap(),
            valid
        );
        for invalid in [
            json!({}),
            json!({"batch": valid, "extra": 1}),
            json!({"batch": valid.to_ascii_uppercase()}),
            json!({"batch": "short"}),
            json!({"batch": valid.replace('a', "g")}),
            json!(["0123456789abcdef0123456789abcdef"]),
        ] {
            let error = validate_batch_handle(&invalid).unwrap_err();
            assert_eq!(error.code, "invalid_batch_handle");
            assert_eq!(error.path.as_deref(), Some("/input/batch"));
        }
    }

    #[test]
    fn test_input_accepts_an_optional_valid_table_only() {
        assert_eq!(validate_test_input(&json!({})).unwrap(), None);
        assert_eq!(
            validate_test_input(&json!({"table": "orders_1"})).unwrap(),
            Some("orders_1".to_owned())
        );
        for invalid in [
            json!([]),
            json!({"table": 1}),
            json!({"table": "orders", "extra": true}),
        ] {
            let error = validate_test_input(&invalid).unwrap_err();
            assert_eq!(error.code, "invalid_input");
        }
        let error = validate_test_input(&json!({"table": "bad-name"})).unwrap_err();
        assert_eq!(error.code, "invalid_identifier");
        let error = validate_test_input(&json!({"table": ""})).unwrap_err();
        assert_eq!(error.code, "invalid_identifier");
    }

    #[test]
    fn target_fence_requires_a_valid_sync_identity_and_monotonic_pair() {
        let fence = TargetFence::parse(&json!({
            "syncId": "p06-timeout",
            "generation": 1,
            "attempt": 7
        }))
        .unwrap();
        assert_eq!(fence.sync_id, "p06-timeout");
        assert!(fence.is_newer_than(1, 6));
        assert!(!fence.is_newer_than(1, 7));
        assert!(!fence.is_newer_than(2, 1));
        for invalid in [
            json!({"syncId": "p06-timeout", "generation": 1}),
            json!({"syncId": "p06-timeout", "generation": 1, "attempt": 1, "extra": true}),
            json!({"syncId": "bad id", "generation": 1, "attempt": 1}),
            json!({"syncId": "", "generation": 1, "attempt": 1}),
            json!({"syncId": "p06-timeout", "generation": 0, "attempt": 1}),
            json!({"syncId": "p06-timeout", "generation": 1, "attempt": 0}),
        ] {
            let error = TargetFence::parse(&invalid).unwrap_err();
            assert_eq!(error.code, "invalid_sync_fence");
            assert_eq!(error.path.as_deref(), Some("/fence"));
        }
        assert!(is_ledger_table(crate::FENCE_TABLE));
    }
}
