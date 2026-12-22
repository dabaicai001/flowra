use flowra_plugin_sdk::{PluginError, Request};
use serde::Deserialize;
use serde_json::{Map, Value, json};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    column: String,
    output: String,
}

fn pointer(base: &str, key: &str) -> String {
    format!("{base}/{}", key.replace('~', "~0").replace('/', "~1"))
}

/// Trim edges and collapse every internal whitespace run into one ASCII
/// space. This is the intentional behavior difference from 0.1.0.
fn handle(request: Request) -> Result<Value, PluginError> {
    if request.operation != "transform" {
        return Err(PluginError::new("unsupported_operation"));
    }
    let config: Config = serde_json::from_value(request.config)
        .map_err(|_| PluginError::at("invalid_config", "/config"))?;
    if !(1..=64).contains(&config.output.len()) {
        return Err(PluginError::at("invalid_output", "/config/output"));
    }
    let records = request
        .input
        .get("records")
        .and_then(Value::as_array)
        .ok_or_else(|| PluginError::at("invalid_input", "/input/records"))?;
    let mut output = Vec::with_capacity(records.len());
    for (index, record) in records.iter().enumerate() {
        let record = record
            .as_object()
            .cloned()
            .ok_or_else(|| PluginError::at("invalid_record", format!("/input/records/{index}")))?;
        let value = record.get(&config.column).ok_or_else(|| {
            PluginError::at(
                "unknown_column",
                pointer(&format!("/input/records/{index}"), &config.column),
            )
        })?;
        let value = value.as_str().ok_or_else(|| {
            PluginError::at(
                "invalid_column",
                pointer(&format!("/input/records/{index}"), &config.column),
            )
        })?;
        let collapsed = value.split_whitespace().collect::<Vec<_>>().join(" ");
        let mut cleaned = Map::new();
        cleaned.insert(config.output.clone(), json!(collapsed));
        for (key, value) in record {
            if key != config.output {
                cleaned.insert(key, value);
            }
        }
        output.push(Value::Object(cleaned));
    }
    Ok(json!({ "records": output }))
}

flowra_plugin_sdk::export_plugin!(handle);

#[cfg(test)]
mod tests {
    use super::*;
    use flowra_plugin_sdk::API_VERSION;

    #[test]
    fn v2_collapses_internal_whitespace() {
        let result = handle(Request {
            api_version: API_VERSION.into(),
            operation: "transform".into(),
            config: json!({ "column": "name", "output": "clean_name" }),
            input: json!({ "records": [{ "name": "  Ada   Lovelace  ", "id": 1 }] }),
        })
        .unwrap();
        assert_eq!(
            result["records"],
            json!([{ "name": "  Ada   Lovelace  ", "id": 1, "clean_name": "Ada Lovelace" }])
        );
    }
}
