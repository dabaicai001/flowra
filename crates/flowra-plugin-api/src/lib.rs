//! Metadata contract only. Describing a plugin never loads executable code.

use semver::Version;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashSet;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    plugin: Plugin,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Plugin {
    id: String,
    name: String,
    version: Version,
    #[serde(rename = "type")]
    kind: Kind,
    category: String,
    description: String,
    sdk_version: u32,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
enum Kind {
    Source,
    Sink,
    Cdc,
    Transform,
    Aggregate,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Form {
    fields: Vec<Field>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Field {
    key: String,
    label: String,
    component: Component,
    #[serde(default)]
    required: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    default: Option<Value>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
enum Component {
    Text,
    Number,
    ColumnSelect,
    SecretRef,
}

/// Validated catalog payload for the Studio client.
#[derive(Serialize)]
pub struct CatalogEntry {
    plugin: Plugin,
    placement: &'static str,
    form: Form,
}

impl CatalogEntry {
    pub fn coordinate(&self) -> String {
        format!("{}@{}", self.plugin.id, self.plugin.version)
    }
}

fn valid_key(value: &str) -> bool {
    value.starts_with(|c: char| c.is_ascii_lowercase())
        && value
            .bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
        && value != "constructor"
        && value != "prototype"
}

/// Validate both files before projecting the entry to a UI surface.
pub fn describe(manifest: &str, schema: &str) -> Result<CatalogEntry, String> {
    let Manifest { plugin } = toml::from_str(manifest).map_err(|e| format!("plugin.toml: {e}"))?;
    if plugin.sdk_version != 1 {
        return Err("unsupported sdk_version (expected 1)".into());
    }
    if !plugin.id.contains('.')
        || !plugin
            .id
            .split('.')
            .all(|part| valid_key(&part.replace('-', "_")))
    {
        return Err("invalid plugin id".into());
    }
    if [&plugin.name, &plugin.category, &plugin.description]
        .iter()
        .any(|s| s.trim().is_empty())
    {
        return Err("name, category and description must not be blank".into());
    }
    let form: Form = serde_json::from_str(schema).map_err(|e| format!("schema.json: {e}"))?;
    let mut keys = HashSet::new();
    for field in &form.fields {
        if !valid_key(&field.key) || !keys.insert(&field.key) || field.label.trim().is_empty() {
            return Err(format!("invalid or duplicate field: {}", field.key));
        }
        if let Some(value) = &field.default {
            let valid = match field.component {
                Component::Text | Component::ColumnSelect => value.is_string(),
                Component::Number => value.is_number(),
                Component::SecretRef => false,
            };
            if !valid {
                return Err(format!("invalid default for {}", field.key));
            }
        }
    }
    let placement = match plugin.kind {
        Kind::Source => "connections",
        Kind::Cdc => "sync-sources",
        Kind::Transform | Kind::Aggregate => "operators",
        Kind::Sink => "outputs",
    };
    Ok(CatalogEntry {
        plugin,
        placement,
        form,
    })
}
