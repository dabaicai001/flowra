use crate::output::OutputLevel;
use flowra_plugin_sdk::PluginError;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeSet;

pub(crate) const MAX_FORM_FIELDS: usize = 64;
pub(crate) const MAX_ID_BYTES: usize = 128;
pub(crate) const MAX_DEPENDENCIES: usize = 16;
const MAX_NAME_CHARS: usize = 120;
const MAX_CATEGORY_CHARS: usize = 80;
const MAX_DESCRIPTION_CHARS: usize = 2000;
const MAX_DEPENDENCY_CONSTRAINT_BYTES: usize = 64;

/// Stable artifact identity. A published job stores all three fields.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PluginArtifact {
    pub id: String,
    pub version: String,
    /// Lowercase hex SHA-256 of the executable artifact.
    pub digest: String,
}

impl PluginArtifact {
    pub fn valid(&self) -> bool {
        valid_plugin_id(&self.id)
            && valid_version(&self.version)
            && self.digest.len() == 64
            && self
                .digest
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    }
}

/// A request snapshot fixed by the Coordinator and delivered to one Worker.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PluginRun {
    pub plugin: PluginArtifact,
    pub operation: String,
    pub config: Value,
    pub input: Value,
}

/// JSON document read from a local payload file for one bounded plugin run.
/// `operation` is optional for transforms, whose only operation is
/// `transform`. Sources must name their operation explicitly.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RunPayload {
    #[serde(default)]
    pub operation: Option<String>,
    #[serde(default = "empty_config")]
    pub config: Value,
    #[serde(default)]
    pub input: Value,
}

fn empty_config() -> Value {
    Value::Object(Map::new())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum PluginKind {
    Source,
    Transform,
    Sink,
}

impl PluginKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Source => "source",
            Self::Transform => "transform",
            Self::Sink => "sink",
        }
    }

    pub fn placement(self) -> Placement {
        match self {
            Self::Source => Placement::Connections,
            Self::Transform => Placement::Operators,
            Self::Sink => Placement::Outputs,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum Placement {
    Connections,
    Operators,
    Outputs,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum Component {
    Text,
    Number,
    ColumnSelect,
    Select,
    SecretRef,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FormField {
    pub key: String,
    pub label: String,
    pub component: Component,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub options: Vec<String>,
    pub required: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default: Option<Value>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PluginForm {
    pub fields: Vec<FormField>,
}

/// One declared plugin dependency. `constraint` is a `semver::VersionReq`
/// expression (`=1.2.3`, `^1.2.3`, `~1.2.3`, `>=1.0.0`, `*`, …). Resolution
/// is offline: it only looks at the installed catalog, never at a registry or
/// the network.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct PluginDependency {
    pub id: String,
    pub constraint: String,
}

impl PluginDependency {
    pub fn matches(&self, version: &str) -> bool {
        let Ok(requirement) = semver::VersionReq::parse(&self.constraint) else {
            return false;
        };
        semver::Version::parse(version).is_ok_and(|version| requirement.matches(&version))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Manifest {
    pub id: String,
    pub name: String,
    pub version: String,
    pub kind: PluginKind,
    pub category: String,
    pub description: String,
    pub sdk_version: u32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub permissions: Vec<String>,
    /// Only sink artifacts declare an output delivery level.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_level: Option<OutputLevel>,
    /// Declared offline dependencies (`id@constraint` in the manifest).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dependencies: Vec<PluginDependency>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawManifest {
    plugin: RawPlugin,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawPlugin {
    id: String,
    name: String,
    version: String,
    #[serde(rename = "type")]
    kind: String,
    category: String,
    description: String,
    sdk_version: u32,
    #[serde(default)]
    permissions: Vec<String>,
    #[serde(default)]
    output_level: Option<String>,
    #[serde(default)]
    dependencies: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawForm {
    fields: Vec<RawField>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawField {
    key: String,
    label: String,
    component: String,
    #[serde(default)]
    options: Vec<String>,
    #[serde(default)]
    required: bool,
    default: Option<Value>,
}

fn valid_segment(segment: &str) -> bool {
    (1..=63).contains(&segment.len())
        && segment.as_bytes()[0].is_ascii_lowercase()
        && segment
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-'))
        && segment != "constructor"
        && segment != "prototype"
}

pub(crate) fn valid_plugin_id(id: &str) -> bool {
    id.len() <= MAX_ID_BYTES && id.split('.').count() >= 2 && id.split('.').all(valid_segment)
}

pub(crate) fn valid_version(version: &str) -> bool {
    version.len() <= 64
        && semver::Version::parse(version).is_ok_and(|parsed| parsed.build.is_empty())
}

fn valid_field_key(key: &str) -> bool {
    (1..=64).contains(&key.len())
        && key.as_bytes()[0].is_ascii_lowercase()
        && key
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        && key != "constructor"
        && key != "prototype"
}

fn bounded_text(value: &str) -> bool {
    !value.trim().is_empty() && value.chars().count() <= MAX_NAME_CHARS
}

fn invalid_manifest() -> PluginError {
    PluginError::at("invalid_manifest", "/plugin")
}

impl Manifest {
    pub fn process_source(&self) -> bool {
        self.kind == PluginKind::Source && self.permissions == [flowra_plugin_sdk::PROCESS_SOURCE]
    }

    pub fn process_sink(&self) -> bool {
        self.kind == PluginKind::Sink && self.permissions == [flowra_plugin_sdk::PROCESS_SINK]
    }

    /// Trusted process plugins (sources and sinks) ship `plugin.py` instead
    /// of `plugin.wasm` and are always authorized by an explicit Worker policy.
    pub fn process_plugin(&self) -> bool {
        self.process_source() || self.process_sink()
    }

    /// Trusted Rust connector executed as a resident native process.
    pub fn native_source(&self) -> bool {
        self.kind == PluginKind::Source && self.permissions == [flowra_plugin_sdk::NATIVE_SOURCE]
    }

    pub fn native_sink(&self) -> bool {
        self.kind == PluginKind::Sink && self.permissions == [flowra_plugin_sdk::NATIVE_SINK]
    }

    pub fn native_plugin(&self) -> bool {
        self.native_source() || self.native_sink()
    }

    pub fn parse(text: &str) -> Result<Self, PluginError> {
        let raw: RawManifest = toml::from_str(text).map_err(|_| invalid_manifest())?;
        let plugin = raw.plugin;
        if !valid_plugin_id(&plugin.id) {
            return Err(PluginError::at("invalid_plugin_id", "/plugin/id"));
        }
        if !bounded_text(&plugin.name) {
            return Err(PluginError::at("invalid_name", "/plugin/name"));
        }
        if plugin.category.trim().is_empty() || plugin.category.chars().count() > MAX_CATEGORY_CHARS
        {
            return Err(PluginError::at("invalid_category", "/plugin/category"));
        }
        if plugin.description.trim().is_empty()
            || plugin.description.chars().count() > MAX_DESCRIPTION_CHARS
        {
            return Err(PluginError::at(
                "invalid_description",
                "/plugin/description",
            ));
        }
        if !valid_version(&plugin.version) {
            return Err(PluginError::at("invalid_version", "/plugin/version"));
        }
        let kind = match plugin.kind.as_str() {
            "source" => PluginKind::Source,
            "transform" => PluginKind::Transform,
            "sink" => PluginKind::Sink,
            "cdc" | "aggregate" => {
                return Err(PluginError::new("unsupported_plugin_type"));
            }
            _ => return Err(PluginError::at("invalid_plugin_type", "/plugin/type")),
        };
        if plugin.sdk_version != flowra_plugin_sdk::SDK_VERSION {
            return Err(PluginError::at(
                "unsupported_sdk_version",
                "/plugin/sdk_version",
            ));
        }
        if plugin.permissions.len() > 8 {
            return Err(PluginError::at(
                "invalid_permissions",
                "/plugin/permissions",
            ));
        }
        let mut seen = BTreeSet::new();
        for (index, permission) in plugin.permissions.iter().enumerate() {
            if !seen.insert(permission.as_str()) {
                return Err(PluginError::at(
                    "invalid_permissions",
                    format!("/plugin/permissions/{index}"),
                ));
            }
            if permission == flowra_plugin_sdk::PROCESS_SOURCE
                && kind == PluginKind::Source
                && plugin.permissions.len() == 1
            {
                continue;
            }
            if permission == flowra_plugin_sdk::PROCESS_SINK
                && kind == PluginKind::Sink
                && plugin.permissions.len() == 1
            {
                continue;
            }
            if permission == flowra_plugin_sdk::NATIVE_SOURCE
                && kind == PluginKind::Source
                && plugin.permissions.len() == 1
            {
                continue;
            }
            if permission == flowra_plugin_sdk::NATIVE_SINK
                && kind == PluginKind::Sink
                && plugin.permissions.len() == 1
            {
                continue;
            }
            if permission != flowra_plugin_sdk::PERMISSION_CLOCK {
                return Err(PluginError::at(
                    "unsupported_permission",
                    format!("/plugin/permissions/{index}"),
                ));
            }
        }
        if kind == PluginKind::Sink
            && !(plugin.permissions == [flowra_plugin_sdk::PROCESS_SINK]
                || plugin.permissions == [flowra_plugin_sdk::NATIVE_SINK])
        {
            return Err(PluginError::at(
                "unsupported_permission",
                "/plugin/permissions",
            ));
        }
        let output_level = match (plugin.output_level.as_deref(), kind) {
            (Some(text), PluginKind::Sink) => Some(
                text.parse::<OutputLevel>()
                    .map_err(|_| PluginError::at("invalid_output_level", "/plugin/output_level"))?,
            ),
            (None, PluginKind::Sink) | (Some(_), _) => {
                return Err(PluginError::at(
                    "invalid_output_level",
                    "/plugin/output_level",
                ));
            }
            (None, _) => None,
        };
        if plugin.dependencies.len() > MAX_DEPENDENCIES {
            return Err(PluginError::at(
                "invalid_dependencies",
                "/plugin/dependencies",
            ));
        }
        let mut dependencies = Vec::with_capacity(plugin.dependencies.len());
        let mut dependency_ids = BTreeSet::new();
        for (index, entry) in plugin.dependencies.iter().enumerate() {
            let Some((id, constraint)) = entry.split_once('@') else {
                return Err(PluginError::at(
                    "invalid_dependencies",
                    format!("/plugin/dependencies/{index}"),
                ));
            };
            let constraint = constraint.trim();
            if !valid_plugin_id(id)
                || id == plugin.id
                || constraint.is_empty()
                || constraint.len() > MAX_DEPENDENCY_CONSTRAINT_BYTES
                || semver::VersionReq::parse(constraint).is_err()
                || !dependency_ids.insert(id.to_owned())
            {
                return Err(PluginError::at(
                    "invalid_dependencies",
                    format!("/plugin/dependencies/{index}"),
                ));
            }
            dependencies.push(PluginDependency {
                id: id.to_owned(),
                constraint: constraint.to_owned(),
            });
        }
        Ok(Self {
            id: plugin.id,
            name: plugin.name,
            version: plugin.version,
            kind,
            category: plugin.category,
            description: plugin.description,
            sdk_version: plugin.sdk_version,
            permissions: plugin.permissions,
            output_level,
            dependencies,
        })
    }

    pub fn artifact(&self, digest: &str) -> PluginArtifact {
        PluginArtifact {
            id: self.id.clone(),
            version: self.version.clone(),
            digest: digest.to_owned(),
        }
    }
}

impl PluginForm {
    pub fn parse(text: &str) -> Result<Self, PluginError> {
        let raw: RawForm =
            serde_json::from_str(text).map_err(|_| PluginError::at("invalid_schema", "/form"))?;
        if raw.fields.len() > MAX_FORM_FIELDS {
            return Err(PluginError::at("invalid_schema", "/form/fields"));
        }
        let mut fields = Vec::with_capacity(raw.fields.len());
        let mut keys = BTreeSet::new();
        for (index, field) in raw.fields.into_iter().enumerate() {
            let base = format!("/form/fields/{index}");
            if !valid_field_key(&field.key) {
                return Err(PluginError::at("invalid_field_key", format!("{base}/key")));
            }
            if !keys.insert(field.key.clone()) {
                return Err(PluginError::at(
                    "duplicate_field_key",
                    format!("{base}/key"),
                ));
            }
            if field.label.trim().is_empty() || field.label.chars().count() > MAX_NAME_CHARS {
                return Err(PluginError::at(
                    "invalid_field_label",
                    format!("{base}/label"),
                ));
            }
            let component = match field.component.as_str() {
                "text" => Component::Text,
                "select" => Component::Select,
                "number" => Component::Number,
                "column-select" => Component::ColumnSelect,
                "secret-ref" => Component::SecretRef,
                _ => {
                    return Err(PluginError::at(
                        "unsupported_field_component",
                        format!("{base}/component"),
                    ));
                }
            };
            if (component == Component::Select) == field.options.is_empty()
                || field.options.len() > 64
                || field.options.iter().any(|s| {
                    s.trim().is_empty() || s.len() > 128 || s.chars().any(char::is_control)
                })
                || field.options.iter().collect::<BTreeSet<_>>().len() != field.options.len()
            {
                return Err(PluginError::at(
                    "invalid_field_options",
                    format!("{base}/options"),
                ));
            }
            if let Some(default) = &field.default {
                let valid = match component {
                    Component::Text | Component::ColumnSelect => default.is_string(),
                    Component::Select => field.options.iter().any(|s| default == s),
                    Component::Number => default.is_number(),
                    Component::SecretRef => {
                        return Err(PluginError::at(
                            "secret_default_forbidden",
                            format!("{base}/default"),
                        ));
                    }
                };
                if !valid {
                    return Err(PluginError::at(
                        "invalid_field_default",
                        format!("{base}/default"),
                    ));
                }
            }
            fields.push(FormField {
                key: field.key,
                label: field.label,
                component,
                options: field.options,
                required: field.required,
                default: field.default,
            });
        }
        Ok(Self { fields })
    }

    pub fn field(&self, key: &str) -> Option<&FormField> {
        self.fields.iter().find(|field| field.key == key)
    }

    /// Validate a configuration object and materialize schema defaults. The
    /// returned object contains exactly the declared keys that have a value.
    pub fn validate(&self, input: &Value) -> Result<Value, PluginError> {
        let object = input
            .as_object()
            .ok_or_else(|| PluginError::at("invalid_config", "/config"))?;
        for key in object.keys() {
            if self.field(key).is_none() {
                return Err(PluginError::at(
                    "unknown_field",
                    format!("/config/{}", escape_pointer(key)),
                ));
            }
        }
        let mut output = Map::new();
        for field in &self.fields {
            let path = format!("/config/{}", field.key);
            let value = match object.get(&field.key) {
                Some(Value::Null) | None => match &field.default {
                    Some(default) => default.clone(),
                    None if field.required => {
                        return Err(PluginError::at("required_field", path));
                    }
                    None => continue,
                },
                Some(value) => {
                    if *value == Value::Null && field.required {
                        return Err(PluginError::at("required_field", path));
                    }
                    value.clone()
                }
            };
            match field.component {
                Component::Select => {
                    if !field.options.iter().any(|s| value == *s) {
                        return Err(PluginError::at("invalid_choice", path));
                    }
                }
                Component::Text | Component::ColumnSelect => {
                    if !value.is_string() {
                        return Err(PluginError::at("invalid_type", path));
                    }
                    if field.component == Component::ColumnSelect
                        && value == Value::String(String::new())
                    {
                        return Err(PluginError::at("invalid_column", path));
                    }
                }
                Component::Number => {
                    if !value.is_number() {
                        return Err(PluginError::at("invalid_type", path));
                    }
                }
                Component::SecretRef => {
                    // F05 has no credential store. Accepting a reference would
                    // claim an authorization check that does not exist yet.
                    if !value.is_null() {
                        return Err(PluginError::at("credential_unavailable", path));
                    }
                    continue;
                }
            }
            output.insert(field.key.clone(), value);
        }
        Ok(Value::Object(output))
    }
}

fn escape_pointer(key: &str) -> String {
    key.replace('~', "~0").replace('/', "~1")
}

#[cfg(test)]
mod tests {
    #[test]
    fn event_output_choices_are_validated() {
        let text = include_str!("../../../../connectors/kafka-sink-rust/schema.json");
        let form = super::PluginForm::parse(text).unwrap();
        for format in ["flowra", "canal", "debezium"] {
            let v = form
                .validate(&serde_json::json!({"profile":"p","format":format}))
                .unwrap();
            assert_eq!(v["format"], format);
        }
        assert_eq!(
            form.validate(&serde_json::json!({"profile":"p"})).unwrap()["format"],
            "flowra"
        );
        assert!(
            form.validate(&serde_json::json!({"profile":"p","format":"other"}))
                .is_err()
        );
        assert!(super::PluginForm::parse(&text.replace("canal", "flowra")).is_err());
        assert!(super::PluginForm::parse(&text.replace("select", "text")).is_err());
        for plugin in [
            include_str!("../../../../connectors/kafka-sink-rust/plugin.toml"),
            include_str!("../../../../connectors/kafka-mirror-rust/plugin.toml"),
            include_str!("../../../../connectors/postgres-cdc-rust/plugin.toml"),
        ] {
            super::Manifest::parse(plugin).unwrap();
        }
    }
    use super::*;
    use serde_json::json;

    const MANIFEST: &str = r#"
[plugin]
id = "org.example.normalize"
name = "规范字段"
version = "0.1.0"
type = "transform"
category = "数据清洗"
description = "清理空白。"
sdk_version = 1
"#;

    const SCHEMA: &str = r#"{"fields":[
        {"key":"column","label":"输入字段","component":"column-select","required":true},
        {"key":"output","label":"输出字段","component":"text","default":"clean_name"}
    ]}"#;

    #[test]
    fn manifest_is_strict_and_versioned() {
        let valid = Manifest::parse(MANIFEST).unwrap();
        assert_eq!(valid.id, "org.example.normalize");
        assert_eq!(valid.kind, PluginKind::Transform);
        assert_eq!(valid.permissions, Vec::<String>::new());
        for (text, code) in [
            (MANIFEST.replace("0.1.0", "1"), "invalid_version"),
            (
                MANIFEST.replace("sdk_version = 1", "sdk_version = 2"),
                "unsupported_sdk_version",
            ),
            (
                MANIFEST.replace("org.example.normalize", "onlyone"),
                "invalid_plugin_id",
            ),
            (
                MANIFEST.replace("org.example.normalize", "Org.example"),
                "invalid_plugin_id",
            ),
            (
                MANIFEST.replace("org.example.normalize", "org.constructor.normalize"),
                "invalid_plugin_id",
            ),
            (
                MANIFEST.replace("type = \"transform\"", "type = \"aggregate\""),
                "unsupported_plugin_type",
            ),
            (
                MANIFEST.replace("type = \"transform\"", "type = \"mystery\""),
                "invalid_plugin_type",
            ),
            (
                MANIFEST.replace(
                    "sdk_version = 1",
                    "sdk_version = 1\npermissions = [\"network\"]",
                ),
                "unsupported_permission",
            ),
            (
                MANIFEST.replace("sdk_version = 1", "sdk_version = 1\nextra = true"),
                "invalid_manifest",
            ),
            (
                MANIFEST.replace(
                    "sdk_version = 1",
                    "sdk_version = 1\npermissions = [\"clock\"]\npermissions = []",
                ),
                "invalid_manifest",
            ),
            (
                MANIFEST.replace("name = \"规范字段\"", "name = \"  \""),
                "invalid_name",
            ),
        ] {
            let error = Manifest::parse(&text).unwrap_err();
            assert_eq!(error.code, code, "unexpected error for {text}: {error:?}");
        }
        let clock = Manifest::parse(&MANIFEST.replace(
            "sdk_version = 1",
            "sdk_version = 1\npermissions = [\"clock\"]",
        ))
        .unwrap();
        assert_eq!(clock.permissions, ["clock"]);
    }

    #[test]
    fn sink_declares_process_permission_and_output_level() {
        let sink = MANIFEST
            .replace("org.example.normalize", "org.example.sink")
            .replace("type = \"transform\"", "type = \"sink\"")
            .replace(
                "sdk_version = 1",
                "sdk_version = 1\npermissions = [\"python-sink-v1\"]\n\
                 output_level = \"end_to_end_exactly_once\"",
            );
        let parsed = Manifest::parse(&sink).unwrap();
        assert_eq!(parsed.kind, PluginKind::Sink);
        assert_eq!(parsed.kind.placement(), Placement::Outputs);
        assert!(parsed.process_sink() && parsed.process_plugin() && !parsed.process_source());
        assert_eq!(
            parsed.output_level,
            Some(crate::output::OutputLevel::EndToEndExactlyOnce)
        );
        for (text, code) in [
            (
                sink.replace("output_level = \"end_to_end_exactly_once\"\n", ""),
                "invalid_output_level",
            ),
            (
                sink.replace("end_to_end_exactly_once", "exactly_once"),
                "invalid_output_level",
            ),
            (
                sink.replace("python-sink-v1", "python-source-v1"),
                "unsupported_permission",
            ),
            (
                sink.replace("permissions = [\"python-sink-v1\"]\n", ""),
                "unsupported_permission",
            ),
            (
                MANIFEST.replace(
                    "sdk_version = 1",
                    "sdk_version = 1\noutput_level = \"at_least_once\"",
                ),
                "invalid_output_level",
            ),
        ] {
            assert_eq!(Manifest::parse(&text).unwrap_err().code, code);
        }
        for level in [
            "at_least_once",
            "per_key_eventual",
            "end_to_end_exactly_once",
        ] {
            assert!(
                Manifest::parse(&sink.replace("end_to_end_exactly_once", level)).is_ok(),
                "{level}"
            );
        }
    }

    #[test]
    fn native_source_and_sink_require_role_specific_rust_permission() {
        let source = MANIFEST
            .replace("org.example.normalize", "org.example.native-source")
            .replace("type = \"transform\"", "type = \"source\"")
            .replace(
                "sdk_version = 1",
                "sdk_version = 1\npermissions = [\"rust-source-v1\"]",
            );
        let parsed = Manifest::parse(&source).unwrap();
        assert!(parsed.native_source() && parsed.native_plugin());
        assert!(!parsed.process_source() && !parsed.native_sink());
        assert_eq!(
            Manifest::parse(&source.replace("rust-source-v1", "rust-sink-v1"))
                .unwrap_err()
                .code,
            "unsupported_permission"
        );

        let sink = MANIFEST
            .replace("org.example.normalize", "org.example.native-sink")
            .replace("type = \"transform\"", "type = \"sink\"")
            .replace(
                "sdk_version = 1",
                "sdk_version = 1\npermissions = [\"rust-sink-v1\"]\n\
                 output_level = \"at_least_once\"",
            );
        let parsed = Manifest::parse(&sink).unwrap();
        assert_eq!(parsed.kind, PluginKind::Sink);
        assert!(parsed.native_sink() && parsed.native_plugin());
        assert!(!parsed.process_sink() && !parsed.native_source());
        assert_eq!(
            Manifest::parse(&sink.replace("output_level = \"at_least_once\"\n", ""))
                .unwrap_err()
                .code,
            "invalid_output_level"
        );
        assert_eq!(
            Manifest::parse(&sink.replace("rust-sink-v1", "rust-source-v1"))
                .unwrap_err()
                .code,
            "unsupported_permission"
        );
        let transform_native = MANIFEST.replace(
            "sdk_version = 1",
            "sdk_version = 1\npermissions = [\"rust-source-v1\"]",
        );
        assert_eq!(
            Manifest::parse(&transform_native).unwrap_err().code,
            "unsupported_permission"
        );
    }

    #[test]
    fn form_rejects_duplicate_unknown_and_unsafe_fields() {
        let form = PluginForm::parse(SCHEMA).unwrap();
        assert_eq!(form.fields.len(), 2);
        assert_eq!(
            form.validate(&json!({"column": "name"})).unwrap(),
            json!({"column": "name", "output": "clean_name"})
        );
        for (schema, code) in [
            (
                r#"{"fields":[{"key":"x","label":"x","component":"text"},{"key":"x","label":"y","component":"text"}]}"#,
                "duplicate_field_key",
            ),
            (
                r#"{"fields":[{"key":"constructor","label":"x","component":"text"}]}"#,
                "invalid_field_key",
            ),
            (
                r#"{"fields":[{"key":"x","label":"x","component":"html"}]}"#,
                "unsupported_field_component",
            ),
            (
                r#"{"fields":[{"key":"x","label":"x","component":"secret-ref","default":"literal"}]}"#,
                "secret_default_forbidden",
            ),
            (
                r#"{"fields":[{"key":"x","label":"x","component":"number","default":"1"}]}"#,
                "invalid_field_default",
            ),
            (r#"{"fields":[],"extra":1}"#, "invalid_schema"),
        ] {
            let error = PluginForm::parse(schema).unwrap_err();
            assert_eq!(error.code, code);
        }
    }

    #[test]
    fn config_validation_reports_paths_and_types() {
        let form = PluginForm::parse(SCHEMA).unwrap();
        for (value, code, path) in [
            (json!([]), "invalid_config", "/config"),
            (json!({"column": 1}), "invalid_type", "/config/column"),
            (
                json!({"column": "name", "output": 2}),
                "invalid_type",
                "/config/output",
            ),
            (json!({"column": ""}), "invalid_column", "/config/column"),
            (json!({"output": "x"}), "required_field", "/config/column"),
            (
                json!({"column": "name", "unknown": 1}),
                "unknown_field",
                "/config/unknown",
            ),
            (json!({"column": null}), "required_field", "/config/column"),
        ] {
            let error = form.validate(&value).unwrap_err();
            assert_eq!(error.code, code);
            assert_eq!(error.path.as_deref(), Some(path));
        }
        let with_secret = PluginForm::parse(
            r#"{"fields":[{"key":"token","label":"凭证","component":"secret-ref"}]}"#,
        )
        .unwrap();
        assert_eq!(with_secret.validate(&json!({})).unwrap(), json!({}));
        assert_eq!(
            with_secret
                .validate(&json!({"token": "raw"}))
                .unwrap_err()
                .code,
            "credential_unavailable"
        );
    }
}
