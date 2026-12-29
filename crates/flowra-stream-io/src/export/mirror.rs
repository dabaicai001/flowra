//! A bounded materialized view of a dedicated Flowra JSON v1 partition.
//! Offset, replay watermark and all key changes commit in the same target transaction.
use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use mysql_async::prelude::Queryable;
use std::collections::BTreeMap;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    stream: String,
    partition: i32,
    batches: profile::Database,
    target: profile::Database,
    backend: String,
}
enum Db {
    Pg(Client),
    My(mysql_async::Pool),
}
pub struct Mirror {
    stage: Client,
    stream: String,
    partition: i32,
    db: Db,
}
type Cursor = (i64, i64, i64, i32, Option<String>, Option<String>);
type Order = (i64, i64, i32);
struct Changes {
    binding: String,
    last: Order,
    next: i64,
    replayed: usize,
    deletes: Vec<String>,
    writes: Vec<(String, Value)>,
}

// Borrow base64 strings from the verified batch. Don't materialize the
// Kafka wrapper or allocate a header map for every message.
#[derive(Deserialize)]
struct Entry<'a> {
    seq: i64,
    #[serde(borrow)]
    event: Message<'a>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Message<'a> {
    partition: i32,
    tombstone: bool,
    value_base64: &'a str,
    key_base64: &'a str,
    #[serde(borrow)]
    headers_base64: Headers<'a>,
}
#[derive(Deserialize)]
struct Headers<'a> {
    #[serde(rename = "flowra.event_id")]
    id: &'a str,
}

fn decode_into(encoded: &str, buf: &mut Vec<u8>) -> Result<()> {
    buf.clear();
    STANDARD
        .decode_vec(encoded, buf)
        .map_err(|_| "invalid_kafka_record")
}

fn collect(page: &[Entry<'_>], stream: &str, partition: i32, cursor: &Cursor) -> Result<Changes> {
    let (mut next, batch, row, part, binding, _) = cursor.clone();
    let mut origin = binding;
    let mut last = (batch, row, part);
    let mut rows = BTreeMap::new();
    let mut replayed = 0;
    let mut buf = Vec::new();
    let mut page_origin: Option<(Value, Value, Value, Vec<String>)> = None;
    for input in page {
        let ev = &input.event;
        if input.seq != next || ev.partition != partition || ev.tombstone {
            return Err("offset_gap");
        }
        next = next.checked_add(1).ok_or("offset_overflow")?;
        decode_into(ev.value_base64, &mut buf)?;
        let mut event: Value = serde_json::from_slice(&buf).map_err(|_| "invalid_event")?;
        let key = event["key"]
            .as_object()
            .filter(|k| !k.is_empty())
            .ok_or("invalid_key")?;
        let encoded = serde_json::to_string(key).map_err(|_| "invalid_key")?;
        let id = event["eventId"].as_str().ok_or("missing_event_id")?;
        let (handle, _) = id.split_once(':').ok_or("invalid_event_id")?;
        let num = |k: &str| {
            event[k]
                .as_i64()
                .filter(|n| *n >= 0)
                .ok_or("invalid_sequence")
        };
        let order = (
            num("batchSeq")?,
            num("rowSeq")?,
            i32::try_from(num("part")?).map_err(|_| "invalid_sequence")?,
        );
        decode_into(ev.headers_base64.id, &mut buf)?;
        if buf != id.as_bytes() {
            return Err("invalid_event");
        }
        decode_into(ev.key_base64, &mut buf)?;
        if !valid_handle(handle)
            || order.0 == 0
            || order.2 > 1
            || id != format!("{handle}:{}:{}", order.1, order.2)
            || encoded.len() > 2048
            || buf != encoded.as_bytes()
            || event["version"] != 1
            || event["input"] != stream
            || !event["table"].is_string()
            || !event["database"].is_string()
        {
            return Err("invalid_event");
        }
        let record = &event["record"];
        let valid = |image: &Value| {
            image.is_object()
                && key
                    .iter()
                    .all(|(name, value)| !value.is_null() && &image[name] == value)
        };
        match event["op"].as_str() {
            Some("d") if valid(&record["before"]) && record.get("after") == Some(&Value::Null) => {}
            Some("r" | "c")
                if valid(&record["after"]) && record.get("before") == Some(&Value::Null) => {}
            Some("u") if valid(&record["after"]) && valid(&record["before"]) => {}
            _ => return Err("invalid_event_images"),
        }
        if let Some((database, schema, table, columns)) = &page_origin {
            if database != &event["database"]
                || schema != &event["schema"]
                || table != &event["table"]
                || !key.keys().eq(columns.iter())
            {
                return Err("binding_changed");
            }
        } else {
            let identity = (
                event["database"].clone(),
                event["schema"].clone(),
                event["table"].clone(),
                key.keys().cloned().collect::<Vec<String>>(),
            );
            let signature = batch_digest(stream, &json!([partition, identity]).to_string());
            if origin.get_or_insert(signature.clone()) != &signature {
                return Err("binding_changed");
            }
            page_origin = Some(identity);
        }
        // A producer restart can repeat an already published prefix at later Kafka offsets.
        if order <= last {
            replayed += 1;
            continue;
        }
        last = order;
        rows.insert(encoded, event["record"]["after"].take());
    }
    let mut changes = Changes {
        binding: origin.ok_or("empty_page")?,
        last,
        next,
        replayed,
        deletes: vec![],
        writes: vec![],
    };
    for (k, v) in rows {
        if v.is_null() {
            changes.deletes.push(k);
        } else {
            changes.writes.push((k, v));
        }
    }
    Ok(changes)
}

impl Adapter for Mirror {
    async fn open(name: &str) -> Result<Self> {
        let (p, v) = profile::named::<Settings>("mirrors", name)?;
        if !profile::identifier(&p.stream) || p.partition < 0 {
            return Err("invalid_stream");
        }
        let db = match p.backend.as_str() {
            "postgres" => Db::Pg(p.target.connect(&v).await?),
            "mysql" => Db::My(p.target.mysql(&v)?),
            _ => return Err("invalid_backend"),
        };
        Ok(Self {
            stage: p.batches.connect(&v).await?,
            stream: p.stream,
            partition: p.partition,
            db,
        })
    }
    async fn run(&mut self, req: NativeRequest) -> Result<Value> {
        if req.config["schema_policy"] != "block"
            || !matches!(req.operation.as_str(), "apply" | "inspect")
            || req.input.as_object().is_none_or(|m| m.len() != 1)
            || std::env::var_os("FLOWRA_NATIVE_SYNC_FENCE").is_some()
        {
            return Err("unsupported_operation");
        }
        let stream = self.stream.as_str();
        let handle = req.input["batch"]
            .as_str()
            .filter(|s| valid_handle(s))
            .ok_or("invalid_handle")?;
        let row=self.stage.query_one("SELECT digest,body FROM flowra_io.batches WHERE stream=$1 AND handle=$2 AND octet_length(body)<=4194304",&[&stream,&handle]).await.map_err(|_|"unknown_batch")?;
        let body: &str = row.get(1);
        let digest = batch_digest(stream, body);
        if digest != row.get::<_, String>(0) || &digest[..32] != handle {
            return Err("corrupt_batch");
        }
        let page: Vec<Entry<'_>> = serde_json::from_str(body).map_err(|_| "corrupt_batch")?;
        if page.is_empty() || page.len() > 500 {
            return Err("invalid_batch");
        }
        let apply = req.operation == "apply";
        let process = |cursor: Cursor| -> Result<(Value, Option<Changes>)> {
            let already = cursor.5.as_deref() == Some(handle);
            let changes = if already {
                None
            } else {
                Some(collect(&page, stream, self.partition, &cursor)?)
            };
            let sink = json!({"sink":{"handle":handle,"schemaStatus":"event","applied":apply&&!already,"alreadyApplied":already,
                "nextOffset":if apply {changes.as_ref().map_or(cursor.0,|c|c.next)}else{cursor.0},
                "rows":page.len(),"replayed":changes.as_ref().map_or(page.len(),|c|c.replayed),"written":changes.as_ref().map_or(0,|c|c.writes.len()),"deleted":changes.as_ref().map_or(0,|c|c.deletes.len()),"output":{"level":"at_least_once"}}});
            Ok((sink, if apply { changes } else { None }))
        };
        match &mut self.db {
            Db::Pg(client) => {
                let tx = client
                    .transaction()
                    .await
                    .map_err(|_| "database_connection")?;
                let r=tx.query_one("SELECT next_offset,batch_seq,row_seq,part,binding,last_handle FROM flowra_io.mirror_offsets WHERE stream=$1 FOR UPDATE",&[&stream]).await.map_err(|_|"missing_cursor")?;
                let (result, changes) =
                    process((r.get(0), r.get(1), r.get(2), r.get(3), r.get(4), r.get(5)))?;
                if let Some(c) = changes {
                    if !c.deletes.is_empty() {
                        tx.execute(
                            "DELETE FROM flowra_io.mirror_rows WHERE stream=$1 AND row_key=ANY($2)",
                            &[&stream, &c.deletes],
                        )
                        .await
                        .map_err(|_| "delete_failed")?;
                    }
                    if !c.writes.is_empty() {
                        let (keys, docs): (Vec<_>, Vec<_>) = c.writes.into_iter().unzip();
                        tx.execute("INSERT INTO flowra_io.mirror_rows(stream,row_key,document) SELECT $1,k,d FROM unnest($2::text[],$3::jsonb[]) AS t(k,d) ON CONFLICT(stream,row_key) DO UPDATE SET document=excluded.document",&[&stream,&keys,&docs]).await.map_err(|_|"upsert_failed")?;
                    }
                    tx.execute("UPDATE flowra_io.mirror_offsets SET next_offset=$2,batch_seq=$3,row_seq=$4,part=$5,binding=$6,last_handle=$7 WHERE stream=$1",&[&stream,&c.next,&c.last.0,&c.last.1,&c.last.2,&c.binding,&handle]).await.map_err(|_|"cursor_failed")?;
                    tx.commit().await.map_err(|_| "commit_unknown")?;
                }
                Ok(result)
            }
            Db::My(pool) => {
                let mut tx = pool
                    .start_transaction(mysql_async::TxOpts::default())
                    .await
                    .map_err(|_| "database_connection")?;
                let cursor:Cursor=tx.exec_first("SELECT next_offset,batch_seq,row_seq,part,binding,last_handle FROM flowra_mirror_offsets WHERE stream=? FOR UPDATE",(stream,)).await.map_err(|_|"cursor_failed")?.ok_or("missing_cursor")?;
                let (result, changes) = process(cursor)?;
                if let Some(c) = changes {
                    if !c.deletes.is_empty() {
                        let sql = format!(
                            "DELETE FROM flowra_mirror_rows WHERE stream=? AND row_key IN ({})",
                            vec!["?"; c.deletes.len()].join(",")
                        );
                        let params = std::iter::once(stream.into())
                            .chain(c.deletes.into_iter().map(mysql_async::Value::from))
                            .collect::<Vec<_>>();
                        tx.exec_drop(sql, params)
                            .await
                            .map_err(|_| "delete_failed")?;
                    }
                    if !c.writes.is_empty() {
                        let sql = format!(
                            "INSERT INTO flowra_mirror_rows(stream,row_key,document) VALUES {} AS incoming ON DUPLICATE KEY UPDATE document=incoming.document",
                            vec!["(?,?,?)"; c.writes.len()].join(",")
                        );
                        let mut params =
                            Vec::<mysql_async::Value>::with_capacity(c.writes.len() * 3);
                        for (k, v) in c.writes {
                            params.push(stream.into());
                            params.push(k.into());
                            params.push(v.to_string().into());
                        }
                        tx.exec_drop(sql, params)
                            .await
                            .map_err(|_| "upsert_failed")?;
                    }
                    tx.exec_drop("UPDATE flowra_mirror_offsets SET next_offset=?,batch_seq=?,row_seq=?,part=?,binding=?,last_handle=? WHERE stream=?",(c.next,c.last.0,c.last.1,c.last.2,c.binding,handle,stream)).await.map_err(|_|"cursor_failed")?;
                    tx.commit().await.map_err(|_| "commit_unknown")?;
                }
                Ok(result)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn reject_offset_gaps_wrong_partitions_and_tombstones() {
        let cursor = (0, 0, -1, 0, None, None);
        for (offset, partition, tombstone) in [(1, 0, false), (0, 1, false), (0, 0, true)] {
            let e = Entry {
                seq: offset,
                event: Message {
                    partition,
                    tombstone,
                    value_base64: "",
                    key_base64: "",
                    headers_base64: Headers { id: "" },
                },
            };
            assert_eq!(
                collect(&[e], "orders", 0, &cursor).err(),
                Some("offset_gap")
            );
        }
    }
}
