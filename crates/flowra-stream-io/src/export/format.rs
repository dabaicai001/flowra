use super::*;
use rskafka::record::Record;
use std::{
    collections::BTreeMap,
    time::{SystemTime, UNIX_EPOCH},
};

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Format {
    Flowra,
    Canal,
    Debezium,
}

impl Format {
    pub fn parse(s: &str) -> Result<Self> {
        match s {
            "flowra" => Ok(Self::Flowra),
            "canal" => Ok(Self::Canal),
            "debezium" => Ok(Self::Debezium),
            _ => Err("invalid_format"),
        }
    }
}

pub(super) struct Schema {
    pub database: String,
    pub table: String,
    pub namespace: Option<String>,
    pub keys: Vec<String>,
    pub names: Vec<String>,
    pub sql_types: Value,
    pub native_types: Value,
}

impl Schema {
    pub fn new(
        database: &str,
        table: &str,
        namespace: Option<String>,
        columns: &Value,
    ) -> Result<Self> {
        let mut keys = vec![];
        let mut names = vec![];
        let mut types = json!({});
        let mut native = json!({});
        for col in columns.as_array().ok_or("invalid_schema")? {
            let name = col["name"].as_str().ok_or("invalid_schema")?;
            let ty = col["native"].as_str().ok_or("invalid_schema")?;
            if name.is_empty() || name.len() > 128 || native.get(name).is_some() {
                return Err("invalid_schema");
            }
            if col["primary"] == true {
                keys.push(name.to_owned());
            }
            names.push(name.to_owned());
            let jdbc = match ty.split([' ', '(']).next().unwrap_or("") {
                "bigint" | "int8" => -5,
                "int" | "integer" | "int4" | "mediumint" => 4,
                "smallint" | "int2" => 5,
                "tinyint" => -6,
                "float" | "real" | "float4" => 7,
                "double" | "float8" => 8,
                "numeric" | "decimal" => 3,
                "date" => 91,
                "time" => 92,
                "timestamp" | "datetime" | "timestamptz" => 93,
                "bool" | "boolean" => 16,
                "char" => 1,
                _ => 12,
            };
            types[name] = json!(jdbc);
            native[name] = json!(ty);
        }
        if keys.is_empty() || names.len() > 256 {
            return Err("invalid_schema");
        }
        Ok(Self {
            database: database.into(),
            table: table.into(),
            namespace,
            keys,
            names,
            sql_types: types,
            native_types: native,
        })
    }
    fn key(&self, row: &Value) -> Result<Value> {
        let obj = row.as_object().ok_or("invalid_row")?;
        if obj.len() != self.names.len() || !self.names.iter().all(|k| obj.contains_key(k)) {
            return Err("schema_changed");
        }
        let mut key = json!({});
        for k in &self.keys {
            if row[k].is_null() || row[k].is_object() || row[k].is_array() {
                return Err("invalid_key");
            }
            key[k] = row[k].clone();
        }
        Ok(key)
    }
}

pub(super) struct Encoder<'a> {
    pub schema: &'a Schema,
    pub input: &'a str,
    pub handle: &'a str,
    pub format: Format,
    pub sequence: i64,
    pub time: SystemTime,
}

pub(super) struct Change<'a> {
    pub before: &'a Value,
    pub after: &'a Value,
    pub snapshot: bool,
    pub index: u64,
    pub source_ms: Option<u64>,
    pub tx: Option<&'a str>,
}

fn canal_row(row: &Value, other: Option<&Value>) -> Result<Value> {
    let mut result = json!({});
    for (name, value) in row.as_object().ok_or("invalid_row")? {
        if other.is_some_and(|o| o[name] == *value) {
            continue;
        }
        result[name] = match value {
            Value::Null | Value::String(_) => value.clone(),
            Value::Bool(_) | Value::Number(_) => Value::String(value.to_string()),
            _ => return Err("unsupported_canal_type"),
        };
    }
    Ok(result)
}

impl Encoder<'_> {
    pub fn encode(&self, c: Change<'_>) -> Result<Vec<Record>> {
        let old = (!c.before.is_null())
            .then(|| self.schema.key(c.before))
            .transpose()?;
        let new = (!c.after.is_null())
            .then(|| self.schema.key(c.after))
            .transpose()?;
        if c.snapshot && (old.is_some() || new.is_none()) {
            return Err("invalid_snapshot");
        }
        match (old, new) {
            (Some(a), Some(b)) if a != b => Ok(vec![
                self.record(
                    &Change {
                        after: &Value::Null,
                        ..c
                    },
                    a,
                    "d",
                    0,
                )?,
                self.record(
                    &Change {
                        before: &Value::Null,
                        ..c
                    },
                    b,
                    "c",
                    1,
                )?,
            ]),
            (Some(_), Some(k)) => Ok(vec![self.record(&c, k, "u", 0)?]),
            (Some(k), None) => Ok(vec![self.record(&c, k, "d", 0)?]),
            (None, Some(k)) => Ok(vec![self.record(
                &c,
                k,
                if c.snapshot { "r" } else { "c" },
                0,
            )?]),
            _ => Err("empty_change"),
        }
    }

    fn record(&self, c: &Change<'_>, key: Value, op: &str, part: u8) -> Result<Record> {
        let s = self.schema;
        let event_id = format!("{}:{}:{}", self.handle, c.index, part);
        let ts = self
            .time
            .duration_since(UNIX_EPOCH)
            .map_err(|_| "clock_error")?
            .as_millis() as u64;
        let mut headers = BTreeMap::new();
        headers.insert("flowra.event_id".to_owned(), event_id.as_bytes().to_vec());
        let value = match self.format {
            Format::Flowra => {
                json!({"version":1,"batchSeq":self.sequence,"rowSeq":c.index,"part":part,"input":self.input,"eventId":event_id,"op":op,"database":s.database,
                "schema":s.namespace,"table":s.table,"key":key,"tx":c.tx,"sourceMs":c.source_ms,
                "record":{"before":c.before,"after":c.after}})
            }
            Format::Canal => {
                let data = canal_row(if op == "d" { c.before } else { c.after }, None)?;
                let old = if op == "u" {
                    json!([canal_row(c.before, Some(c.after))?])
                } else {
                    Value::Null
                };
                json!({"id":c.index,"database":s.database,"table":s.table,"pkNames":s.keys,"isDdl":false,
                    "type":match op{"d"=>"DELETE","u"=>"UPDATE",_=>"INSERT"},"es":c.source_ms.unwrap_or(ts),
                    "ts":ts,"sql":"","sqlType":s.sql_types,"mysqlType":s.native_types,"data":[data],"old":old})
            }
            Format::Debezium => json!({"before":c.before,"after":c.after,"op":op,"ts_ms":ts,
                "source":{"name":self.input,"db":s.database,"schema":s.namespace,"table":s.table,
                    "snapshot":if c.snapshot{"true"}else{"false"},"ts_ms":c.source_ms},"transaction":null}),
        };
        let bytes = |v: &Value| serde_json::to_vec(v).map_err(|_| "encode_failed");
        Ok(Record {
            key: Some(bytes(&key)?),
            value: Some(bytes(&value)?),
            headers,
            timestamp: self.time.into(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn images_and_replay() {
        let schema = Schema::new(
            "shop",
            "orders",
            None,
            &json!([{"name":"id","native":"bigint","primary":true},{"name":"v","native":"text"}]),
        )
        .unwrap();
        let a = json!({"id":1,"v":null});
        let b = json!({"id":1,"v":"中文"});
        let changed = json!({"id":2,"v":"中文"});
        for format in [Format::Flowra, Format::Canal, Format::Debezium] {
            let e = Encoder {
                schema: &schema,
                input: "orders",
                handle: "batch",
                format,
                sequence: 1,
                time: SystemTime::now(),
            };
            let encode = |before, after, snapshot| {
                e.encode(Change {
                    before,
                    after,
                    snapshot,
                    index: 1,
                    source_ms: Some(100),
                    tx: None,
                })
            };
            for (before, after, snapshot, op) in [
                (&Value::Null, &a, true, "r"),
                (&Value::Null, &a, false, "c"),
                (&a, &b, false, "u"),
                (&b, &Value::Null, false, "d"),
            ] {
                let events = encode(before, after, snapshot).unwrap();
                assert_eq!(events, encode(before, after, snapshot).unwrap());
                let msg: Value = serde_json::from_slice(events[0].value.as_ref().unwrap()).unwrap();
                match format {
                    Format::Flowra => {
                        assert_eq!(msg["record"]["before"], *before);
                        assert_eq!(msg["record"]["after"], *after);
                        assert_eq!(msg["op"], op);
                    }
                    Format::Canal => {
                        assert_eq!(msg["data"][0]["id"], "1");
                        if op == "u" {
                            assert_eq!(msg["old"], json!([{"v":null}]));
                        }
                        if op == "d" {
                            assert_eq!(msg["type"], "DELETE");
                        }
                    }
                    Format::Debezium => {
                        assert_eq!(msg["before"], *before);
                        assert_eq!(msg["after"], *after);
                        assert_eq!(msg["op"], op);
                    }
                }
            }
            let split = encode(&a, &changed, false).unwrap();
            assert_eq!(split.len(), 2);
            assert_ne!(split[0].key, split[1].key);
            assert_ne!(split[0].headers, split[1].headers);
            assert!(encode(&a, &b, true).is_err());
            assert!(encode(&Value::Null, &Value::Null, false).is_err());
        }
        assert!(Format::parse("unknown").is_err());
    }
}
