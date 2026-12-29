//! Independent, immutable WASM packages. Each invocation is a bounded batch,
//! not a CDC stream. No external side effects, cross-batch state or I/O.
use flowra_plugin_sdk::{PluginError, Request};
use serde_json::{Value, json};
use std::collections::BTreeSet;

fn handle(request: Request) -> Result<Value, PluginError> {
    run(option_env!("FLOWRA_OPERATOR").unwrap_or("count"), request)
}
flowra_plugin_sdk::export_plugin!(handle);

fn run(kind: &str, request: Request) -> Result<Value, PluginError> {
    if request.operation != "transform" {
        return Err(PluginError::new("unsupported_operation"));
    }
    let rows = request.input["records"]
        .as_array()
        .ok_or_else(|| PluginError::at("invalid_input", "/input/records"))?;
    if rows.len() > 100 {
        return Err(PluginError::at("too_many_records", "/input/records"));
    }
    let param = |k: &str| {
        request.config[k]
            .as_str()
            .filter(|s| !s.is_empty() && s.len() <= 128)
            .ok_or_else(|| PluginError::at("invalid_config", format!("/config/{k}")))
    };
    let mut result = Vec::new();
    let mut seen = BTreeSet::new();
    let mut sum = 0_i64;
    for (i, row) in rows.iter().enumerate() {
        let path = format!("/input/records/{i}");
        let mut row = row
            .as_object()
            .cloned()
            .ok_or_else(|| PluginError::at("invalid_record", &path))?;
        if kind == "count" {
            continue;
        }
        let key = param("column")?;
        let field = format!("{path}/{}", key.replace('~', "~0").replace('/', "~1"));
        let v = row
            .get(key)
            .ok_or_else(|| PluginError::at("unknown_column", &field))?;
        let invalid = || PluginError::at("invalid_column", &field);
        match kind {
            "uppercase" | "lowercase" => {
                let s = v.as_str().ok_or_else(invalid)?;
                let text = if kind == "uppercase" {
                    s.to_uppercase()
                } else {
                    s.to_lowercase()
                };
                row.insert(key.into(), Value::String(text));
            }
            "rename" => {
                let to = param("output")?;
                if row.contains_key(to) {
                    return Err(PluginError::at("column_exists", "/config/output"));
                }
                let value = row.remove(key).ok_or_else(invalid)?;
                row.insert(to.into(), value);
            }
            "project" => row.retain(|k, _| k == key),
            "drop" => {
                row.remove(key);
            }
            "filter" => {
                if v.as_str().ok_or_else(invalid)? != param("value")? {
                    continue;
                }
            }
            "distinct" | "unique" => {
                if !seen.insert(v.to_string()) {
                    if kind == "unique" {
                        return Err(PluginError::at("duplicate_value", field));
                    }
                    continue;
                }
            }
            "require" => {
                if v.is_null() || v.as_str().is_some_and(|s| s.trim().is_empty()) {
                    return Err(PluginError::at("empty_value", field));
                }
            }
            "sum" => {
                sum = sum
                    .checked_add(v.as_i64().ok_or_else(invalid)?)
                    .ok_or_else(|| PluginError::at("sum_overflow", field))?;
                continue;
            }
            _ => return Err(PluginError::new("unsupported_operation")),
        }
        result.push(Value::Object(row));
    }
    match kind {
        "count" => result.push(json!({"count":rows.len()})),
        "sum" => result.push(json!({"sum":sum})),
        _ => {}
    }
    Ok(json!({"records":result}))
}

#[cfg(test)]
mod tests {
    use super::*;
    fn apply(kind: &str, rows: Value) -> Result<Value, PluginError> {
        run(
            kind,
            Request {
                api_version: "v1".into(),
                operation: "transform".into(),
                config: json!({"column":"a","output":"b","value":"X"}),
                input: json!({"records":rows}),
            },
        )
        .map(|v| v["records"].clone())
    }
    #[test]
    fn columns_and_order() {
        let rows = json!([{"a":"X","n":1},{"a":"y"},{"a":"X"}]);
        for (kind, expected) in [
            ("uppercase", json!([{"a":"X","n":1},{"a":"Y"},{"a":"X"}])),
            ("lowercase", json!([{"a":"x","n":1},{"a":"y"},{"a":"x"}])),
            ("project", json!([{"a":"X"},{"a":"y"},{"a":"X"}])),
            ("drop", json!([{"n":1},{},{}])),
            ("rename", json!([{"b":"X","n":1},{"b":"y"},{"b":"X"}])),
            ("filter", json!([{"a":"X","n":1},{"a":"X"}])),
            ("distinct", json!([{"a":"X","n":1},{"a":"y"}])),
            ("count", json!([{"count":3}])),
            ("require", rows.clone()),
        ] {
            assert_eq!(apply(kind, rows.clone()).unwrap(), expected);
        }
        assert_eq!(
            apply("sum", json!([{"a":-1},{"a":3}])).unwrap(),
            json!([{"sum":2}])
        );
        assert_eq!(apply("count", json!([])).unwrap(), json!([{"count":0}]));
    }
    #[test]
    fn refuses_invalid_data() {
        for (kind, rows, code) in [
            ("unique", json!([{"a":1},{"a":1}]), "duplicate_value"),
            ("require", json!([{"a":" "}]), "empty_value"),
            ("rename", json!([{"a":1,"b":0}]), "column_exists"),
            ("sum", json!([{"a":i64::MAX},{"a":1}]), "sum_overflow"),
            ("sum", json!([{"a":1.5}]), "invalid_column"),
            ("filter", json!([{}]), "unknown_column"),
            (
                "count",
                Value::Array(vec![json!({}); 101]),
                "too_many_records",
            ),
        ] {
            assert_eq!(apply(kind, rows).unwrap_err().code, code)
        }
    }
}
