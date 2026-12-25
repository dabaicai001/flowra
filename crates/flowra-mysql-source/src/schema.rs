//! Source schema discovery, preflight checks and primary-key range helpers.

use std::collections::BTreeSet;

use flowra_plugin_sdk::PluginError;
use mysql_async::prelude::*;
use mysql_async::{Conn, Row, Value};
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};
use sha2::{Digest, Sha256};

use crate::limits::Limits;
use crate::{bounded_message, err};

pub const MAX_COLUMNS: usize = 256;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Integer,
    Float,
    Decimal,
    Text,
    Date,
    DateTime,
    Timestamp,
    Time,
}

impl Kind {
    fn flowra_type(self) -> &'static str {
        match self {
            Kind::Integer => "integer",
            Kind::Float => "number",
            _ => "string",
        }
    }

    fn from_native(data_type: &str) -> Option<Self> {
        Some(match data_type {
            "tinyint" | "smallint" | "mediumint" | "int" | "bigint" => Kind::Integer,
            "float" | "double" => Kind::Float,
            "decimal" | "numeric" => Kind::Decimal,
            "varchar" | "char" | "tinytext" | "text" | "mediumtext" | "longtext" => Kind::Text,
            "date" => Kind::Date,
            "datetime" => Kind::DateTime,
            "timestamp" => Kind::Timestamp,
            "time" => Kind::Time,
            _ => return None,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub kind: Kind,
    pub native: String,
    pub nullable: bool,
    pub primary: bool,
    pub unsigned: bool,
}

impl Column {
    pub fn to_json(&self) -> Json {
        json!({
            "name": self.name,
            "type": self.kind.flowra_type(),
            "native": self.native,
            "nullable": self.nullable,
            "primary": self.primary,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableSchema {
    pub database: String,
    pub table: String,
    pub key: Column,
    pub columns: Vec<Column>,
    pub digest: String,
}

impl TableSchema {
    pub fn schema_json(&self) -> Json {
        Json::Array(self.columns.iter().map(Column::to_json).collect())
    }

    pub fn column(&self, name: &str) -> Option<&Column> {
        self.columns.iter().find(|column| column.name == name)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Pk {
    Signed(i64),
    Unsigned(u64),
}

impl Pk {
    pub fn from_json(value: &Json, unsigned: bool) -> Result<Self, PluginError> {
        if unsigned {
            value
                .as_u64()
                .map(Self::Unsigned)
                .ok_or_else(|| err("invalid_primary_key"))
        } else {
            value
                .as_i64()
                .map(Self::Signed)
                .ok_or_else(|| err("invalid_primary_key"))
        }
    }

    pub fn to_json(self) -> Json {
        match self {
            Self::Signed(value) => Json::from(value),
            Self::Unsigned(value) => Json::from(value),
        }
    }

    pub fn to_mysql(self) -> Value {
        match self {
            Self::Signed(value) => Value::Int(value),
            Self::Unsigned(value) => Value::UInt(value),
        }
    }

    pub fn from_mysql(value: &Value, unsigned: bool) -> Result<Self, PluginError> {
        match (value, unsigned) {
            (Value::Int(value), false) => Ok(Self::Signed(*value)),
            (Value::UInt(value), true) => Ok(Self::Unsigned(*value)),
            (Value::Bytes(bytes), false) => std::str::from_utf8(bytes)
                .ok()
                .and_then(|text| text.parse::<i64>().ok())
                .map(Self::Signed)
                .ok_or_else(|| err("invalid_primary_key")),
            (Value::Bytes(bytes), true) => std::str::from_utf8(bytes)
                .ok()
                .and_then(|text| text.parse::<u64>().ok())
                .map(Self::Unsigned)
                .ok_or_else(|| err("invalid_primary_key")),
            (Value::UInt(value), false) => i64::try_from(*value)
                .map(Self::Signed)
                .map_err(|_| err("invalid_primary_key")),
            (Value::Int(value), true) => u64::try_from(*value)
                .map(Self::Unsigned)
                .map_err(|_| err("invalid_primary_key")),
            _ => Err(err("invalid_primary_key")),
        }
    }
}

pub fn identifier(name: &str) -> Result<String, PluginError> {
    if !(1..=64).contains(&name.len())
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'$'))
    {
        return Err(PluginError::at("invalid_identifier", "/config/table"));
    }
    Ok(format!("`{name}`"))
}

fn opt_text(row: &Row, index: usize) -> Option<String> {
    match row.as_ref(index) {
        Some(Value::Bytes(bytes)) => String::from_utf8(bytes.clone()).ok(),
        _ => None,
    }
}

fn text(row: &Row, index: usize) -> Result<String, PluginError> {
    opt_text(row, index).ok_or_else(|| err("invalid_catalog_row"))
}

pub async fn describe(
    conn: &mut Conn,
    database: &str,
    table: &str,
    incremental: bool,
) -> Result<TableSchema, PluginError> {
    identifier(table)?;
    let table_row = conn
        .exec_first::<Row, _, _>(
            "SELECT ENGINE, TABLE_TYPE FROM information_schema.TABLES \
             WHERE TABLE_SCHEMA = ? AND BINARY TABLE_NAME = ? LIMIT 1",
            (database, table),
        )
        .await
        .map_err(|error| PluginError::detail("mysql_error", None, bounded_message(error)))?
        .ok_or_else(|| PluginError::at("table_not_found", "/config/table"))?;
    let engine = opt_text(&table_row, 0).unwrap_or_default();
    let table_type = opt_text(&table_row, 1).unwrap_or_default();
    if engine != "InnoDB" || table_type != "BASE TABLE" {
        return Err(PluginError::at("innodb_required", "/config/table"));
    }

    let rows = conn
        .exec::<Row, _, _>(
            "SELECT COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, IS_NULLABLE, COLUMN_KEY, EXTRA, \
                    GENERATION_EXPRESSION \
             FROM information_schema.COLUMNS \
             WHERE TABLE_SCHEMA = ? AND BINARY TABLE_NAME = ? \
             ORDER BY ORDINAL_POSITION LIMIT 257",
            (database, table),
        )
        .await
        .map_err(|error| PluginError::detail("mysql_error", None, bounded_message(error)))?;
    if rows.is_empty() || rows.len() > MAX_COLUMNS {
        return Err(PluginError::at("unsupported_columns", "/config/table"));
    }
    let mut columns = Vec::with_capacity(rows.len());
    let mut generated = false;
    for row in &rows {
        let name = text(row, 0)?;
        identifier(&name).map_err(|_| PluginError::at("invalid_identifier", "/config/table"))?;
        let data_type = text(row, 1)?;
        let native = text(row, 2)?;
        let nullable = text(row, 3)? == "YES";
        let extra = opt_text(row, 5).unwrap_or_default();
        let expression = opt_text(row, 6).unwrap_or_default();
        generated |= extra.to_ascii_uppercase().contains("GENERATED") || !expression.is_empty();
        let kind = Kind::from_native(&data_type)
            .ok_or_else(|| PluginError::at("unsupported_column_type", "/config/table"))?;
        columns.push(Column {
            name,
            kind,
            native: native.clone(),
            nullable,
            primary: false,
            unsigned: native.to_ascii_lowercase().contains("unsigned"),
        });
    }
    if incremental && generated {
        return Err(PluginError::at(
            "generated_column_unsupported",
            "/config/table",
        ));
    }

    let keys = conn
        .exec::<String, _, _>(
            "SELECT COLUMN_NAME FROM information_schema.STATISTICS \
             WHERE TABLE_SCHEMA = ? AND BINARY TABLE_NAME = ? AND INDEX_NAME = 'PRIMARY' \
             ORDER BY SEQ_IN_INDEX",
            (database, table),
        )
        .await
        .map_err(|error| PluginError::detail("mysql_error", None, bounded_message(error)))?;
    if keys.len() != 1 {
        return Err(PluginError::at(
            "single_integer_key_required",
            "/config/table",
        ));
    }
    let key_name = &keys[0];
    let key_index = columns
        .iter()
        .position(|column| &column.name == key_name)
        .ok_or_else(|| PluginError::at("primary_key_required", "/config/table"))?;
    if columns[key_index].kind != Kind::Integer || columns[key_index].nullable {
        return Err(PluginError::at(
            "single_integer_key_required",
            "/config/table",
        ));
    }
    columns[key_index].primary = true;
    let key = columns[key_index].clone();

    if incremental {
        let fk: Option<u8> = conn
            .exec_first(
                "SELECT 1 FROM information_schema.KEY_COLUMN_USAGE \
                 WHERE TABLE_SCHEMA = ? AND BINARY TABLE_NAME = ? \
                   AND REFERENCED_TABLE_NAME IS NOT NULL LIMIT 1",
                (database, table),
            )
            .await
            .map_err(|error| PluginError::detail("mysql_error", None, bounded_message(error)))?;
        if fk.is_some() {
            return Err(PluginError::at("foreign_key_unsupported", "/config/table"));
        }
    }
    let schema_json = Json::Array(columns.iter().map(Column::to_json).collect());
    let digest = hex::encode(Sha256::digest(
        serde_json::to_vec(&schema_json).map_err(|_| err("invalid_source_data"))?,
    ));
    Ok(TableSchema {
        database: database.to_owned(),
        table: table.to_owned(),
        key,
        columns,
        digest,
    })
}

#[derive(Clone, Debug)]
pub struct Preflight {
    pub row_image: String,
    pub server_uuid: String,
    pub version: String,
    pub row_metadata: String,
    pub checksum: String,
    pub lower_case_table_names: u64,
    pub retention_seconds: u64,
    pub gtid_mode: String,
}

pub async fn preflight(
    conn: &mut Conn,
    limits: &Limits,
    cdc: bool,
) -> Result<Preflight, PluginError> {
    let row = conn
        .query_first::<Row, _>(
            "SELECT VERSION(), @@server_uuid, @@log_bin, @@binlog_format, @@binlog_row_image, \
                    @@binlog_row_metadata, @@binlog_checksum, @@lower_case_table_names, \
                    @@binlog_expire_logs_seconds, @@session.time_zone, @@gtid_mode, \
                    @@binlog_transaction_compression",
        )
        .await
        .map_err(|error| PluginError::detail("mysql_error", None, bounded_message(error)))?
        .ok_or_else(|| err("preflight_failed"))?;
    let version = text(&row, 0)?;
    let server_uuid = text(&row, 1)?;
    let log_bin: i64 = row.get(2).ok_or_else(|| err("preflight_failed"))?;
    let format = text(&row, 3)?;
    let image = text(&row, 4)?;
    let metadata = text(&row, 5)?;
    let checksum = text(&row, 6)?;
    let lower_case_table_names: u64 = row.get(7).ok_or_else(|| err("preflight_failed"))?;
    let retention_seconds: u64 = row.get(8).ok_or_else(|| err("preflight_failed"))?;
    let time_zone = text(&row, 9)?;
    let gtid_mode = text(&row, 10)?;
    let compression: i64 = row.get(11).unwrap_or(0);
    if !version.starts_with("8.0.") {
        return Err(err("unsupported_mysql_version"));
    }
    if log_bin == 0 {
        return Err(err("binlog_disabled"));
    }
    if format != "ROW" {
        return Err(err("binlog_not_row"));
    }
    if image != "FULL" {
        return Err(err("incomplete_row_image"));
    }
    if time_zone != "+00:00" {
        return Err(err("timezone_not_utc"));
    }
    if lower_case_table_names != 0 {
        return Err(err("case_sensitive_names_required"));
    }
    if retention_seconds < limits.min_binlog_retention_seconds {
        return Err(err("retention_too_short"));
    }
    if cdc {
        if metadata != "FULL" {
            return Err(err("full_metadata_required"));
        }
        if checksum != "CRC32" {
            return Err(err("crc32_required"));
        }
        if compression != 0 {
            return Err(err("binlog_transaction_compression_unsupported"));
        }
    }

    let grants = conn
        .query::<Row, _>("SHOW GRANTS FOR CURRENT_USER")
        .await
        .map_err(|error| PluginError::detail("mysql_error", None, bounded_message(error)))?;
    let mut privileges = BTreeSet::new();
    for row in grants {
        if let Some(statement) = opt_text(&row, 0)
            && let Some(rest) = statement.strip_prefix("GRANT ")
            && let Some((list, _)) = rest.split_once(" ON ")
        {
            for privilege in list.split(", ") {
                privileges.insert(privilege.trim().to_owned());
            }
        }
    }
    let all = privileges.contains("ALL PRIVILEGES");
    for required in [
        "SELECT",
        "RELOAD",
        "REPLICATION CLIENT",
        "REPLICATION SLAVE",
    ] {
        if !all && !privileges.contains(required) {
            return Err(err("replication_grants_required"));
        }
    }
    Ok(Preflight {
        row_image: image,
        server_uuid,
        version,
        row_metadata: metadata,
        checksum,
        lower_case_table_names,
        retention_seconds,
        gtid_mode,
    })
}

pub fn quote_table(database: &str, table: &str) -> Result<String, PluginError> {
    Ok(format!("{}.{}", identifier(database)?, identifier(table)?))
}

pub fn columns_sql(columns: &[Column]) -> String {
    columns
        .iter()
        .map(|column| format!("`{}`", column.name))
        .collect::<Vec<_>>()
        .join(",")
}
