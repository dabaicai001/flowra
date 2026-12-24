//! Deterministic, lossless-enough JSON encoding shared by snapshot reads and
//! binlog row events. Both paths use the column schema to pick one canonical
//! representation, so a row read by a snapshot and the same row emitted by
//! binlog compare equal as JSON objects.

use flowra_plugin_sdk::PluginError;
use mysql_async::binlog::value::BinlogValue;
use mysql_async::{Row, Value};
use serde_json::{Map, Number, Value as Json};
use time::OffsetDateTime;

use crate::err;
use crate::schema::{Column, Kind};

fn timestamp_text(seconds: i64, micros: u32) -> Result<String, PluginError> {
    let time =
        OffsetDateTime::from_unix_timestamp(seconds).map_err(|_| err("timestamp_out_of_range"))?;
    let base = format!(
        "{:04}-{:02}-{:02} {:02}:{:02}:{:02}",
        time.year(),
        u8::from(time.month()),
        time.day(),
        time.hour(),
        time.minute(),
        time.second()
    );
    if micros == 0 {
        Ok(base)
    } else {
        Ok(format!("{base}.{micros:06}"))
    }
}

fn date_text(date: (u16, u8, u8, u8, u8, u8, u32), kind: Kind) -> String {
    let (year, month, day, hour, minute, second, micros) = date;
    match kind {
        Kind::Date => format!("{year:04}-{month:02}-{day:02}"),
        _ => {
            let base = format!("{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}");
            if micros == 0 {
                base
            } else {
                format!("{base}.{micros:06}")
            }
        }
    }
}

fn time_text(
    negative: bool,
    days: u32,
    hours: u8,
    minutes: u8,
    seconds: u8,
    micros: u32,
) -> String {
    let total_hours = u64::from(days) * 24 + u64::from(hours);
    let sign = if negative { "-" } else { "" };
    let base = format!("{sign}{total_hours:02}:{minutes:02}:{seconds:02}");
    if micros == 0 {
        base
    } else {
        format!("{base}.{micros:06}")
    }
}

fn number(value: f64) -> Result<Json, PluginError> {
    if !value.is_finite() {
        return Err(err("non_finite_float"));
    }
    Number::from_f64(value)
        .map(Json::Number)
        .ok_or_else(|| err("non_finite_float"))
}

fn utf8(bytes: &[u8]) -> Result<Json, PluginError> {
    String::from_utf8(bytes.to_vec())
        .map(Json::String)
        .map_err(|_| err("invalid_text_encoding"))
}

fn parse_epoch_bytes(bytes: &[u8]) -> Result<(i64, u32), PluginError> {
    let text = std::str::from_utf8(bytes).map_err(|_| err("invalid_timestamp"))?;
    let (secs, frac) = match text.split_once('.') {
        Some((secs, frac)) => (secs, Some(frac)),
        None => (text, None),
    };
    let seconds: i64 = secs.parse().map_err(|_| err("invalid_timestamp"))?;
    let micros = match frac {
        None => 0,
        Some(frac) => {
            if frac.is_empty() || frac.len() > 6 || !frac.bytes().all(|b| b.is_ascii_digit()) {
                return Err(err("invalid_timestamp"));
            }
            let padded = format!("{frac:0<6}");
            padded
                .parse::<u32>()
                .map_err(|_| err("invalid_timestamp"))?
        }
    };
    Ok((seconds, micros))
}

fn raw_to_json(value: &Value, kind: Kind) -> Result<Json, PluginError> {
    match (value, kind) {
        (Value::NULL, _) => Ok(Json::Null),
        (Value::Int(value), Kind::Integer) => Ok(Json::from(*value)),
        (Value::UInt(value), Kind::Integer) => Ok(Json::from(*value)),
        (Value::Float(value), Kind::Float) => number(f64::from(*value)),
        (Value::Double(value), Kind::Float) => number(*value),
        (Value::Float(value), Kind::Integer | Kind::Decimal) => Ok(Json::String(value.to_string())),
        (Value::Double(value), Kind::Integer | Kind::Decimal) => {
            Ok(Json::String(value.to_string()))
        }
        (Value::Int(value), Kind::Decimal) => Ok(Json::String(value.to_string())),
        (Value::UInt(value), Kind::Decimal) => Ok(Json::String(value.to_string())),
        (Value::Bytes(bytes), Kind::Text | Kind::Decimal) => utf8(bytes),
        (Value::Bytes(bytes), Kind::Timestamp) => {
            let (seconds, micros) = parse_epoch_bytes(bytes)?;
            Ok(Json::String(timestamp_text(seconds, micros)?))
        }
        (Value::Int(seconds), Kind::Timestamp) => Ok(Json::String(timestamp_text(*seconds, 0)?)),
        (Value::UInt(seconds), Kind::Timestamp) => {
            let seconds = i64::try_from(*seconds).map_err(|_| err("timestamp_out_of_range"))?;
            Ok(Json::String(timestamp_text(seconds, 0)?))
        }
        (
            Value::Date(year, month, day, hour, minute, second, micros),
            Kind::Date | Kind::DateTime | Kind::Timestamp,
        ) => Ok(Json::String(date_text(
            (*year, *month, *day, *hour, *minute, *second, *micros),
            kind,
        ))),
        (Value::Time(negative, days, hours, minutes, seconds, micros), Kind::Time) => {
            Ok(Json::String(time_text(
                *negative, *days, *hours, *minutes, *seconds, *micros,
            )))
        }
        (Value::Bytes(bytes), Kind::Integer) => {
            let text = std::str::from_utf8(bytes).map_err(|_| err("invalid_integer"))?;
            if let Ok(value) = text.parse::<i64>() {
                Ok(Json::from(value))
            } else if let Ok(value) = text.parse::<u64>() {
                Ok(Json::from(value))
            } else {
                Err(err("invalid_integer"))
            }
        }
        _ => Err(err("value_type_mismatch")),
    }
}

/// Encode one decoded binlog value for a schema column.
pub fn encode_binlog_value(value: &BinlogValue<'_>, column: &Column) -> Result<Json, PluginError> {
    match value {
        BinlogValue::Value(value) => raw_to_json(value, column.kind),
        BinlogValue::Jsonb(_) | BinlogValue::JsonDiff(_) => Err(err("unsupported_column_type")),
    }
}

/// Encode one row decoded by `mysql_common`'s binlog row reader.
pub fn encode_binlog_row(row: &Row, columns: &[Column]) -> Result<Map<String, Json>, PluginError> {
    if row.len() != columns.len() {
        return Err(err("binlog_column_count_mismatch"));
    }
    let mut object = Map::new();
    for (index, column) in columns.iter().enumerate() {
        let value = row
            .as_ref(index)
            .ok_or_else(|| err("incomplete_row_image"))?;
        object.insert(column.name.clone(), raw_to_json(value, column.kind)?);
    }
    Ok(object)
}

/// Encode one row returned by a snapshot/preview query.
pub fn encode_snapshot_row(
    row: &Row,
    columns: &[Column],
) -> Result<Map<String, Json>, PluginError> {
    if row.len() != columns.len() {
        return Err(err("snapshot_column_count_mismatch"));
    }
    let mut object = Map::new();
    for (index, column) in columns.iter().enumerate() {
        let value = row
            .as_ref(index)
            .ok_or_else(|| err("incomplete_row_image"))?;
        object.insert(column.name.clone(), raw_to_json(value, column.kind)?);
    }
    Ok(object)
}

/// Parse the configured single integer primary key from a JSON row.
pub fn row_key(
    value: &Map<String, Json>,
    column: &Column,
) -> Result<crate::schema::Pk, PluginError> {
    let value = value
        .get(&column.name)
        .ok_or_else(|| err("missing_primary_key"))?;
    crate::schema::Pk::from_json(value, column.unsigned)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn date_time_and_timestamp_encodings_are_canonical() {
        assert_eq!(
            raw_to_json(&Value::Date(2026, 12, 24, 15, 1, 2, 0), Kind::DateTime).unwrap(),
            Json::String("2026-12-24 15:01:02".into())
        );
        assert_eq!(
            raw_to_json(&Value::Date(2026, 12, 24, 0, 0, 0, 0), Kind::Date).unwrap(),
            Json::String("2026-12-24".into())
        );
        assert_eq!(
            raw_to_json(&Value::Time(true, 1, 2, 3, 4, 5), Kind::Time).unwrap(),
            Json::String("-26:03:04.000005".into())
        );
        assert_eq!(
            raw_to_json(&Value::Int(0), Kind::Timestamp).unwrap(),
            Json::String("1970-01-01 00:00:00".into())
        );
        assert_eq!(
            raw_to_json(&Value::Bytes(b"0.500000".to_vec()), Kind::Timestamp).unwrap(),
            Json::String("1970-01-01 00:00:00.500000".into())
        );
    }

    #[test]
    fn type_mismatch_and_non_finite_values_fail_explicitly() {
        assert_eq!(
            raw_to_json(&Value::Bytes(b"abc".to_vec()), Kind::Integer)
                .unwrap_err()
                .code,
            "invalid_integer"
        );
        assert_eq!(
            raw_to_json(&Value::Double(f64::NAN), Kind::Float)
                .unwrap_err()
                .code,
            "non_finite_float"
        );
        assert_eq!(
            raw_to_json(&Value::Date(2026, 1, 1, 0, 0, 0, 0), Kind::Text)
                .unwrap_err()
                .code,
            "value_type_mismatch"
        );
    }
}
