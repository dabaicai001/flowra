//! Target-table introspection, canonical column contracts and structural
//! change classification. Pure classification is covered by unit tests.

use std::collections::{BTreeMap, BTreeSet};

use flowra_plugin_sdk::PluginError;
use flowra_store::canonical_json_sha256_hex;
use mysql_async::prelude::*;
use mysql_async::{Conn, Row, Value};
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;

use crate::model::valid_identifier;
use crate::{at, bounded_message, err};

pub(crate) const MAX_COLUMNS: usize = 256;

/// The five-field source/target column contract. Field order matches the
/// canonical document persisted in the ledger schema_json column.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SinkColumn {
    pub name: String,
    #[serde(rename = "type")]
    pub kind: String,
    pub native: String,
    pub nullable: bool,
    pub primary: bool,
}

impl SinkColumn {
    fn normalized(mut self) -> Self {
        self.native = self.native.to_ascii_lowercase();
        self
    }

    fn valid(&self) -> bool {
        valid_identifier(&self.name)
            && matches!(self.kind.as_str(), "integer" | "number" | "string")
    }
}

#[derive(Clone, Debug)]
pub(crate) struct TargetColumn {
    pub base: SinkColumn,
    pub has_default: bool,
    pub auto_increment: bool,
}

#[derive(Clone, Debug)]
pub(crate) struct TargetSchema {
    pub columns: Vec<TargetColumn>,
    pub canonical: Vec<SinkColumn>,
    pub digest: String,
}

pub(crate) enum SchemaChange {
    Additive { code: &'static str, detail: String },
    Dangerous { code: &'static str, detail: String },
}

impl SchemaChange {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Additive { code, .. } | Self::Dangerous { code, .. } => code,
        }
    }

    pub fn detail(&self) -> &str {
        match self {
            Self::Additive { detail, .. } | Self::Dangerous { detail, .. } => detail,
        }
    }

    pub fn is_additive(&self) -> bool {
        matches!(self, Self::Additive { .. })
    }
}

pub(crate) fn mysql_error(error: mysql_async::Error) -> PluginError {
    let code = match &error {
        mysql_async::Error::Server(server) => match server.code {
            1045 => "authentication_failed",
            1044 | 1142 | 1143 | 1227 | 1228 => "permission_denied",
            1146 => "target_table_missing",
            1205 => "lock_timeout",
            1213 => "deadlock",
            1366 => "target_data_error",
            1406 => "target_value_too_long",
            _ => "target_database_error",
        },
        mysql_async::Error::Io(_) => "connection_failed",
        _ => "target_database_error",
    };
    PluginError::detail(code, None, bounded_message(error))
}

fn opt_text(row: &Row, index: usize) -> Option<String> {
    match row.as_ref(index) {
        Some(Value::Bytes(bytes)) => String::from_utf8(bytes.clone()).ok(),
        _ => None,
    }
}

fn text(row: &Row, index: usize, field: &str) -> Result<String, PluginError> {
    opt_text(row, index).ok_or_else(|| {
        PluginError::detail(
            "target_catalog_malformed",
            None,
            format!("missing or malformed {field}"),
        )
    })
}

pub(crate) async fn check_version(conn: &mut Conn) -> Result<(), PluginError> {
    let row = conn
        .query_first::<Row, _>("SELECT VERSION()")
        .await
        .map_err(mysql_error)?
        .ok_or_else(|| err("target_catalog_malformed"))?;
    let version = text(&row, 0, "VERSION()")?;
    if version.starts_with("8.0.") {
        Ok(())
    } else {
        Err(at("unsupported_mysql_version", "/config/profile"))
    }
}

pub(crate) async fn table_exists(
    conn: &mut Conn,
    database: &str,
    table: &str,
) -> Result<bool, PluginError> {
    let found = conn
        .exec_first::<Row, _, _>(
            "SELECT 1 FROM information_schema.TABLES \
             WHERE TABLE_SCHEMA = ? AND BINARY TABLE_NAME = ? LIMIT 1",
            (database, table),
        )
        .await
        .map_err(mysql_error)?;
    Ok(found.is_some())
}

pub(crate) async fn introspect(
    conn: &mut Conn,
    database: &str,
    table: &str,
) -> Result<TargetSchema, PluginError> {
    if !valid_identifier(table) {
        return Err(at("invalid_identifier", "/config/profile"));
    }
    let table_row = conn
        .exec_first::<Row, _, _>(
            "SELECT ENGINE, TABLE_TYPE FROM information_schema.TABLES \
             WHERE TABLE_SCHEMA = ? AND BINARY TABLE_NAME = ? LIMIT 1",
            (database, table),
        )
        .await
        .map_err(mysql_error)?
        .ok_or_else(|| at("target_table_missing", "/config/profile"))?;
    let engine = opt_text(&table_row, 0).unwrap_or_default();
    let table_type = opt_text(&table_row, 1).unwrap_or_default();
    if engine != "InnoDB" || table_type != "BASE TABLE" {
        return Err(at("target_engine_unsupported", "/config/profile"));
    }

    let rows = conn
        .exec::<Row, _, _>(
            "SELECT COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, IS_NULLABLE, COLUMN_DEFAULT, EXTRA \
             FROM information_schema.COLUMNS \
             WHERE TABLE_SCHEMA = ? AND BINARY TABLE_NAME = ? \
             ORDER BY ORDINAL_POSITION LIMIT 257",
            (database, table),
        )
        .await
        .map_err(mysql_error)?;
    if rows.is_empty() || rows.len() > MAX_COLUMNS {
        return Err(at("target_schema_unsupported", "/config/profile"));
    }
    let primary = conn
        .exec::<String, _, _>(
            "SELECT COLUMN_NAME FROM information_schema.STATISTICS \
             WHERE TABLE_SCHEMA = ? AND BINARY TABLE_NAME = ? AND INDEX_NAME = 'PRIMARY' \
             ORDER BY SEQ_IN_INDEX",
            (database, table),
        )
        .await
        .map_err(mysql_error)?;
    let primary: BTreeSet<String> = primary.into_iter().collect();
    let mut seen = BTreeSet::new();
    let mut columns = Vec::with_capacity(rows.len());
    for row in &rows {
        let name = text(row, 0, "COLUMN_NAME")?;
        if !valid_identifier(&name) || !seen.insert(name.clone()) {
            return Err(at("target_schema_unsupported", "/config/profile"));
        }
        let data_type = text(row, 1, "DATA_TYPE")?.to_ascii_lowercase();
        let native = text(row, 2, "COLUMN_TYPE")?.to_ascii_lowercase();
        let nullable = text(row, 3, "IS_NULLABLE")? == "YES";
        let default = row.as_ref(4);
        let has_default_value = !matches!(default, None | Some(Value::NULL));
        let extra = opt_text(row, 5).unwrap_or_default().to_ascii_lowercase();
        let auto_increment = extra.contains("auto_increment");
        let kind = match data_type.as_str() {
            "tinyint" | "smallint" | "mediumint" | "int" | "bigint" => "integer",
            "float" | "double" => "number",
            "decimal" | "numeric" | "char" | "varchar" | "tinytext" | "text" | "mediumtext"
            | "longtext" | "date" | "datetime" | "timestamp" | "time" => "string",
            _ => return Err(at("target_schema_unsupported", "/config/profile")),
        };
        columns.push(TargetColumn {
            base: SinkColumn {
                name: name.clone(),
                kind: kind.to_owned(),
                native,
                nullable,
                primary: primary.contains(&name),
            },
            has_default: nullable
                || has_default_value
                || auto_increment
                || extra.contains("default_generated"),
            auto_increment,
        });
    }
    let canonical: Vec<SinkColumn> = columns.iter().map(|column| column.base.clone()).collect();
    let digest = digest_columns(&canonical)?;
    Ok(TargetSchema {
        columns,
        canonical,
        digest,
    })
}

pub(crate) fn digest_columns(columns: &[SinkColumn]) -> Result<String, PluginError> {
    let value = serde_json::to_value(columns).map_err(|_| err("invalid_schema_digest"))?;
    canonical_json_sha256_hex(&value).map_err(|_| err("invalid_schema_digest"))
}

pub(crate) fn parse_source_columns(schema: &Json) -> Result<Vec<SinkColumn>, PluginError> {
    let Some(items) = schema.as_array() else {
        return Err(err("source_schema_corrupt"));
    };
    if items.is_empty() || items.len() > MAX_COLUMNS {
        return Err(err("source_schema_corrupt"));
    }
    let mut columns = Vec::with_capacity(items.len());
    let mut names = BTreeSet::new();
    for item in items {
        let column: SinkColumn =
            serde_json::from_value(item.clone()).map_err(|_| err("source_schema_corrupt"))?;
        let column = column.normalized();
        if !column.valid() || !names.insert(column.name.clone()) {
            return Err(err("source_schema_corrupt"));
        }
        columns.push(column);
    }
    if columns.iter().filter(|column| column.primary).count() != 1 {
        return Err(err("source_schema_corrupt"));
    }
    Ok(columns)
}

pub(crate) fn parse_contract(text: &str) -> Result<Vec<SinkColumn>, PluginError> {
    let value: Json = serde_json::from_str(text).map_err(|_| err("sink_ledger_corrupt"))?;
    let Some(items) = value.as_array() else {
        return Err(err("sink_ledger_corrupt"));
    };
    if items.is_empty() || items.len() > MAX_COLUMNS {
        return Err(err("sink_ledger_corrupt"));
    }
    let mut columns = Vec::with_capacity(items.len());
    let mut names = BTreeSet::new();
    for item in items {
        let column: SinkColumn =
            serde_json::from_value(item.clone()).map_err(|_| err("sink_ledger_corrupt"))?;
        let column = column.normalized();
        if !column.valid() || !names.insert(column.name.clone()) {
            return Err(err("sink_ledger_corrupt"));
        }
        columns.push(column);
    }
    Ok(columns)
}

pub(crate) fn encode_contract(columns: &[SinkColumn]) -> Result<String, PluginError> {
    serde_json::to_string(columns).map_err(|_| err("sink_ledger_corrupt"))
}

/// Classify the current target table against the applied contract.
/// Returns `None` when both canonical contracts are identical.
pub(crate) fn classify(contract: &[SinkColumn], target: &[TargetColumn]) -> Option<SchemaChange> {
    let current: Vec<SinkColumn> = target.iter().map(|column| column.base.clone()).collect();
    if current == contract {
        return None;
    }
    let old_map: BTreeMap<&str, &SinkColumn> = contract
        .iter()
        .map(|column| (column.name.as_str(), column))
        .collect();
    let new_map: BTreeMap<&str, &TargetColumn> = target
        .iter()
        .map(|column| (column.base.name.as_str(), column))
        .collect();
    let old_pk: Vec<&str> = contract
        .iter()
        .filter(|column| column.primary)
        .map(|column| column.name.as_str())
        .collect();
    let new_pk: Vec<&str> = target
        .iter()
        .filter(|column| column.base.primary)
        .map(|column| column.base.name.as_str())
        .collect();
    if old_pk != new_pk {
        return Some(SchemaChange::Dangerous {
            code: "primary_key_changed",
            detail: format!("primary key changed from {old_pk:?} to {new_pk:?}"),
        });
    }
    let removed: Vec<&str> = contract
        .iter()
        .filter(|column| !new_map.contains_key(column.name.as_str()))
        .map(|column| column.name.as_str())
        .collect();
    if !removed.is_empty() {
        return Some(SchemaChange::Dangerous {
            code: "column_removed",
            detail: format!("removed columns: {}", removed.join(", ")),
        });
    }
    let changed: Vec<&str> = contract
        .iter()
        .filter(|column| {
            new_map
                .get(column.name.as_str())
                .is_some_and(|new| new.base != **column)
        })
        .map(|column| column.name.as_str())
        .collect();
    if !changed.is_empty() {
        return Some(SchemaChange::Dangerous {
            code: "column_changed",
            detail: format!("changed columns: {}", changed.join(", ")),
        });
    }
    let old_existing: Vec<&str> = contract
        .iter()
        .filter(|column| new_map.contains_key(column.name.as_str()))
        .map(|column| column.name.as_str())
        .collect();
    let new_existing: Vec<&str> = target
        .iter()
        .filter(|column| old_map.contains_key(column.base.name.as_str()))
        .map(|column| column.base.name.as_str())
        .collect();
    if old_existing != new_existing {
        return Some(SchemaChange::Dangerous {
            code: "column_reordered",
            detail: "existing columns changed order".to_owned(),
        });
    }
    let added: Vec<&TargetColumn> = target
        .iter()
        .filter(|column| !old_map.contains_key(column.base.name.as_str()))
        .collect();
    if added.is_empty() {
        return None;
    }
    let unsafe_added: Vec<&str> = added
        .iter()
        .filter(|column| column.base.primary || column.auto_increment || !column.has_default)
        .map(|column| column.base.name.as_str())
        .collect();
    if !unsafe_added.is_empty() {
        return Some(SchemaChange::Dangerous {
            code: "incompatible_added_column",
            detail: format!(
                "added columns lack a safe default: {}",
                unsafe_added.join(", ")
            ),
        });
    }
    Some(SchemaChange::Additive {
        code: "columns_added",
        detail: format!(
            "added nullable/default columns: {}",
            added
                .iter()
                .map(|column| column.base.name.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        ),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn col(name: &str, native: &str, nullable: bool, primary: bool) -> SinkColumn {
        SinkColumn {
            name: name.into(),
            kind: if native.starts_with("int") || native.starts_with("bigint") {
                "integer"
            } else {
                "string"
            }
            .into(),
            native: native.into(),
            nullable,
            primary,
        }
    }

    fn target(columns: Vec<(SinkColumn, bool, bool)>) -> Vec<TargetColumn> {
        columns
            .into_iter()
            .map(|(base, has_default, auto_increment)| TargetColumn {
                base,
                has_default,
                auto_increment,
            })
            .collect()
    }

    #[test]
    fn identical_contracts_are_in_sync() {
        let contract = vec![
            col("id", "int", false, true),
            col("note", "varchar(64)", true, false),
        ];
        let table = target(vec![
            (contract[0].clone(), false, false),
            (contract[1].clone(), true, false),
        ]);
        assert!(classify(&contract, &table).is_none());
    }

    #[test]
    fn additive_columns_require_a_safe_default_and_preserve_existing_order() {
        let contract = vec![
            col("id", "int", false, true),
            col("note", "varchar(64)", true, false),
        ];
        let mut safe = contract.clone();
        safe.push(col("memo", "varchar(32)", true, false));
        let change = classify(
            &contract,
            &target(vec![
                (safe[0].clone(), false, false),
                (safe[1].clone(), true, false),
                (safe[2].clone(), true, false),
            ]),
        )
        .expect("additive change");
        assert!(change.is_additive());
        assert_eq!(change.code(), "columns_added");
        assert!(change.detail().contains("memo"));

        let mut unsafe_added = contract.clone();
        unsafe_added.push(col("required", "varchar(32)", false, false));
        let change = classify(
            &contract,
            &target(vec![
                (unsafe_added[0].clone(), false, false),
                (unsafe_added[1].clone(), true, false),
                (unsafe_added[2].clone(), false, false),
            ]),
        )
        .expect("dangerous change");
        assert!(!change.is_additive());
        assert_eq!(change.code(), "incompatible_added_column");
        assert!(change.detail().contains("required"));
    }

    #[test]
    fn dangerous_changes_are_never_additive() {
        let contract = vec![
            col("id", "int", false, true),
            col("note", "varchar(64)", true, false),
            col("amount", "decimal(10,2)", true, false),
        ];
        let cases = vec![
            (
                "primary_key_changed",
                target(vec![
                    (col("id", "int", false, false), false, false),
                    (col("note", "varchar(64)", true, true), true, false),
                    (contract[2].clone(), true, false),
                ]),
            ),
            (
                "column_removed",
                target(vec![
                    (contract[0].clone(), false, false),
                    (contract[1].clone(), true, false),
                ]),
            ),
            (
                "column_changed",
                target(vec![
                    (contract[0].clone(), false, false),
                    (col("note", "varchar(32)", true, false), true, false),
                    (contract[2].clone(), true, false),
                ]),
            ),
            (
                "column_reordered",
                target(vec![
                    (contract[0].clone(), false, false),
                    (contract[2].clone(), true, false),
                    (contract[1].clone(), true, false),
                ]),
            ),
            (
                "incompatible_added_column",
                target(vec![
                    (contract[0].clone(), false, false),
                    (contract[1].clone(), true, false),
                    (contract[2].clone(), true, false),
                    (col("auto", "bigint", false, false), false, true),
                ]),
            ),
        ];
        for (expected, table) in cases {
            let change = classify(&contract, &table).expect("change");
            assert!(!change.is_additive(), "{expected} must be dangerous");
            assert_eq!(change.code(), expected);
        }
    }

    #[test]
    fn source_schema_requires_unique_valid_columns_and_one_primary_key() {
        let good = Json::Array(vec![
            serde_json::json!({"name":"id","type":"integer","native":"bigint","nullable":false,"primary":true}),
            serde_json::json!({"name":"note","type":"string","native":"varchar(64)","nullable":true,"primary":false}),
        ]);
        let columns = parse_source_columns(&good).unwrap();
        assert_eq!(columns.len(), 2);
        assert_eq!(digest_columns(&columns).unwrap().len(), 64);
        for bad in [
            Json::Array(vec![]),
            Json::Array(vec![
                serde_json::json!({"name":"id","type":"integer","native":"int","nullable":false,"primary":false}),
            ]),
            Json::Array(vec![
                serde_json::json!({"name":"id","type":"integer","native":"int","nullable":false,"primary":true}),
                serde_json::json!({"name":"id","type":"string","native":"varchar(8)","nullable":true,"primary":false}),
            ]),
            Json::Array(vec![
                serde_json::json!({"name":"bad-name","type":"integer","native":"int","nullable":false,"primary":true}),
            ]),
            Json::Array(vec![
                serde_json::json!({"name":"id","type":"uuid","native":"int","nullable":false,"primary":true}),
            ]),
        ] {
            assert_eq!(
                parse_source_columns(&bad).unwrap_err().code,
                "source_schema_corrupt"
            );
        }
    }
}
