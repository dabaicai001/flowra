use flowra_plugin_sdk::{PluginError, Request};
use serde::Deserialize;
use serde_json::{Value, json};

const MAX_ROWS: u64 = 1000;
const MAX_PAGE: u64 = 100;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    count: u64,
    prefix: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Page {
    #[serde(default)]
    offset: u64,
    #[serde(default = "default_limit")]
    limit: u64,
}

fn default_limit() -> u64 {
    100
}

fn schema() -> Value {
    json!({
        "schema": [
            { "name": "id", "type": "integer", "nullable": false },
            { "name": "name", "type": "string", "nullable": false }
        ]
    })
}

fn read(config: &Config, page: Page) -> Result<Value, PluginError> {
    if !(1..=MAX_PAGE).contains(&page.limit) {
        return Err(PluginError::at("invalid_value", "/input/limit"));
    }
    let start = page.offset.min(config.count);
    let take = page.limit.min(config.count - start);
    let records: Vec<Value> = (start..start + take)
        .map(|offset| {
            let id = offset + 1;
            json!({ "id": id, "name": format!("{}-{id}", config.prefix) })
        })
        .collect();
    let next = start + take;
    let done = next >= config.count;
    Ok(json!({
        "records": records,
        "next": if done { Value::Null } else { json!(next) },
        "done": done
    }))
}

fn handle(request: Request) -> Result<Value, PluginError> {
    let config: Config = serde_json::from_value(request.config)
        .map_err(|_| PluginError::at("invalid_config", "/config"))?;
    if !(1..=MAX_ROWS).contains(&config.count) {
        return Err(PluginError::at("invalid_value", "/config/count"));
    }
    if config.prefix.is_empty() || config.prefix.chars().count() > 64 {
        return Err(PluginError::at("invalid_value", "/config/prefix"));
    }
    match request.operation.as_str() {
        "discover" => Ok(schema()),
        "read" => {
            let page: Page = if request.input.is_null() {
                Page {
                    offset: 0,
                    limit: default_limit(),
                }
            } else {
                serde_json::from_value(request.input)
                    .map_err(|_| PluginError::at("invalid_input", "/input"))?
            };
            read(&config, page)
        }
        _ => Err(PluginError::new("unsupported_operation")),
    }
}

flowra_plugin_sdk::export_plugin!(handle);

#[cfg(test)]
mod tests {
    use super::*;
    use flowra_plugin_sdk::API_VERSION;

    fn request(operation: &str, input: Value) -> Request {
        Request {
            api_version: API_VERSION.into(),
            operation: operation.into(),
            config: json!({ "count": 5, "prefix": "row" }),
            input,
        }
    }

    #[test]
    fn discovers_the_stable_schema() {
        let result = handle(request("discover", Value::Null)).unwrap();
        assert_eq!(result["schema"][0]["name"], "id");
        assert_eq!(result["schema"][1]["name"], "name");
    }

    #[test]
    fn reads_bounded_pages_and_stops_at_the_end() {
        let first = handle(request("read", json!({ "offset": 0, "limit": 2 }))).unwrap();
        assert_eq!(first["records"].as_array().unwrap().len(), 2);
        assert_eq!(first["records"][0], json!({ "id": 1, "name": "row-1" }));
        assert_eq!(first["next"], 2);
        assert_eq!(first["done"], false);
        let last = handle(request("read", json!({ "offset": 4, "limit": 100 }))).unwrap();
        assert_eq!(last["records"], json!([{ "id": 5, "name": "row-5" }]));
        assert!(last["next"].is_null());
        assert_eq!(last["done"], true);
    }
}
