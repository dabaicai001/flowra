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

/// Trim leading and trailing Unicode whitespace from the configured column.
/// Records keep every other field; the output field is added or replaced.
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
        let mut cleaned = Map::new();
        cleaned.insert(config.output.clone(), json!(value.trim()));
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

    fn request(config: Value, records: Value) -> Request {
        Request {
            api_version: API_VERSION.into(),
            operation: "transform".into(),
            config,
            input: json!({ "records": records }),
        }
    }

    #[test]
    fn trims_only_the_edge_whitespace_and_keeps_other_fields() {
        let result = handle(request(
            json!({ "column": "name", "output": "clean_name" }),
            json!([{ "name": "  Ada  ", "id": 1 }, { "name": "  Ada  Lovelace ", "id": 2 }]),
        ))
        .unwrap();
        assert_eq!(
            result["records"],
            json!([
                { "name": "  Ada  ", "id": 1, "clean_name": "Ada" },
                { "name": "  Ada  Lovelace ", "id": 2, "clean_name": "Ada  Lovelace" }
            ])
        );
    }

    #[test]
    fn output_may_replace_the_source_column() {
        let result = handle(request(
            json!({ "column": "name", "output": "name" }),
            json!([{ "name": "\tAda\n" }]),
        ))
        .unwrap();
        assert_eq!(result["records"], json!([{ "name": "Ada" }]));
    }

    #[test]
    fn bad_column_points_at_the_record_field() {
        let error = handle(request(
            json!({ "column": "missing", "output": "clean" }),
            json!([{ "name": "Ada" }]),
        ))
        .unwrap_err();
        assert_eq!(error.code, "unknown_column");
        assert_eq!(error.path.as_deref(), Some("/input/records/0/missing"));
    }
}
