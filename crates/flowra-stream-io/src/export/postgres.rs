use super::*;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Feed {
    stream: String,
    source: profile::Database,
    batches: profile::Database,
}

pub struct Source {
    stream: String,
    session: Session,
    db: Client,
}

// Query the catalog rather than reading a business row or guessing keys from JSON.
const CATALOG: &str = "SELECT current_database()::text, n.nspname::text,c.relname::text,
 s.valid,s.generation,s.floor_seq,s.next_seq,
 jsonb_agg(jsonb_build_object('name',a.attname,'native',t.typname,'nullable',NOT a.attnotnull,
    'primary',a.attnum=ANY((i.indkey::smallint[])[0:i.indnkeyatts-1]),
    'type',CASE WHEN t.typname IN ('int2','int4','int8') THEN 'integer'
                WHEN t.typname IN ('float4','float8') THEN 'number'
                WHEN t.typname='bool' THEN 'boolean' ELSE 'string' END) ORDER BY a.attnum)
 FROM flowra_cdc.status s CROSS JOIN flowra_cdc.feed f
 JOIN pg_class c ON c.oid=f.relation JOIN pg_namespace n ON n.oid=c.relnamespace
 JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped
 JOIN pg_type t ON t.oid=a.atttypid
 JOIN pg_index i ON i.indrelid=c.oid AND i.indisprimary
 GROUP BY n.nspname,c.relname,s.valid,s.generation,s.floor_seq,s.next_seq";

impl Adapter for Source {
    async fn open(name: &str) -> Result<Self> {
        let (p, v) = profile::named::<Feed>("feeds", name)?;
        if !profile::identifier(&p.stream) {
            return Err("invalid_stream");
        }
        Ok(Self {
            stream: p.stream,
            session: Session::Postgres(p.source.connect(&v).await?),
            db: p.batches.connect(&v).await?,
        })
    }
    async fn run(&mut self, req: NativeRequest) -> Result<Value> {
        let Session::Postgres(source) = &self.session else {
            return Err("invalid_source");
        };
        let row = source
            .query_one(CATALOG, &[])
            .await
            .map_err(|_| "feed_unavailable")?;
        let database: String = row.get(0);
        let schema: String = row.get(1);
        let table: String = row.get(2);
        let valid: Option<bool> = row.get(3);
        let generation: i64 = row.get(4);
        let floor: i64 = row.get(5);
        let next: i64 = row.get(6);
        let columns: Value = row.get(7);
        if valid != Some(true) || generation != 1 {
            return Err("source_generation_changed");
        }
        if req.config["table"]
            .as_str()
            .is_some_and(|t| !t.is_empty() && t != table)
        {
            return Err("table_mismatch");
        }
        // Avoid precision loss through the JSON decoder for arbitrary numeric/JSON types.
        if columns.as_array().is_none_or(|cols| {
            cols.iter().any(|c| {
                !matches!(
                    c["native"].as_str(),
                    Some(
                        "int2"
                            | "int4"
                            | "int8"
                            | "text"
                            | "varchar"
                            | "bpchar"
                            | "bool"
                            | "float4"
                            | "float8"
                            | "date"
                            | "time"
                            | "timestamp"
                            | "timestamptz"
                            | "uuid"
                    )
                )
            })
        }) {
            return Err("unsupported_column_type");
        }
        let binding = json!({"database":database,"namespace":schema,"table":table,"columns":columns,"generation":generation});
        let head = self
            .db
            .query_one(
                "SELECT sync_id,head,next_seq FROM flowra_io.export_heads WHERE stream=$1",
                &[&self.stream],
            )
            .await
            .map_err(|_| "stream_not_provisioned")?;
        let sync: String = head.get(0);
        let parent: Option<String> = head.get(1);
        let start: i64 = head.get(2);
        if req.operation == "discover" {
            return Ok(
                json!({"schema":columns,"tables":[table],"feedId":self.stream,"ownerSync":sync,
                "preflight":{"kind":FEED,"valid":true,"generation":generation,"floor":floor,"next":next}}),
            );
        }
        if req.operation != "snapshot"
            || req.input.get("rangePlan").is_some()
            || req.config["table"] != table
            || req.config["follow_seconds"] != 0
            || req.input["snapshotId"] != format!("{sync}-g1")
            || req.config["cdc"] != parent.as_deref().unwrap_or("start")
        {
            return Err("source_cursor_mismatch");
        }
        let page = self.session.page_for(start, 400, Some(generation)).await?;
        let id = &req.input["snapshotId"];
        if page.is_empty() && parent.is_some() {
            return Ok(
                json!({"snapshot":{"idle":true,"snapshotId":id,"parent":parent,"table":table,
                "position":{"generation":generation,"next":start},"changes":0,"transactions":0,"ddlEvents":0}}),
            );
        }
        let body = serde_json::to_string(
            &json!({"source":binding,"snapshotId":id,"parent":parent,"start":start,"rows":page}),
        )
        .map_err(|_| "invalid_page")?;
        if body.len() > 4194304 {
            return Err("page_too_large");
        }
        // The first reader wins. Concurrent retries return the original immutable page.
        let tx = self.db.transaction().await.map_err(|_| "staging_failed")?;
        tx.query_one("SELECT 1 FROM flowra_io.export_heads WHERE stream=$1 AND head IS NOT DISTINCT FROM $2 AND next_seq=$3 FOR SHARE",
            &[&self.stream,&parent,&start]).await.map_err(|_|"stale_cursor")?;
        tx.execute(
            "INSERT INTO flowra_io.export_pages(stream,body) VALUES($1,$2) ON CONFLICT DO NOTHING",
            &[&self.stream, &body],
        )
        .await
        .map_err(|_| "staging_failed")?;
        let stored: String = tx
            .query_one(
                "SELECT body FROM flowra_io.export_pages WHERE stream=$1",
                &[&self.stream],
            )
            .await
            .map_err(|_| "staging_failed")?
            .get(0);
        let original: Value = serde_json::from_str(&stored).map_err(|_| "invalid_page")?;
        if original["source"] != binding
            || original["parent"] != json!(parent)
            || original["snapshotId"] != *id
            || original["start"] != start
        {
            return Err("pending_page_mismatch");
        }
        let rows = original["rows"].as_array().ok_or("invalid_page")?.len();
        let handle = batch_digest(&self.stream, &stored);
        let end = start.checked_add(rows as i64).ok_or("offset_overflow")?;
        tx.commit().await.map_err(|_| "staging_failed")?;
        Ok(
            json!({"snapshot":{"snapshotId":id,"handle":&handle[..32],"parent":parent,"table":table,
            "position":{"generation":generation,"next":end},"base":{"rowCount":rows},"shardCount":1,"changes":rows}}),
        )
    }
}
