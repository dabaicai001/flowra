use super::*;
use flowra_mysql_source::{RowChange, SnapshotHandle};
use flowra_store::ObjectKind;
use rskafka::{
    client::partition::{Compression, OffsetAt, PartitionClient},
    record::Record,
};
use tokio_postgres::Transaction;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Output {
    stream: String,
    batches: profile::Database,
    endpoint: profile::Endpoint,
    mysql: Option<Storage>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Storage {
    state: StateSource,
    objects: ObjectsSource,
}

pub struct Target {
    db: Client,
    kafka: Box<PartitionClient>,
    stream: String,
    endpoint: Value,
    store: Option<HandleStore>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    #[serde(rename = "profile")]
    _profile: String,
    format: String,
    schema_policy: String,
    batch_rows: usize,
    batch_bytes: usize,
}
impl Config {
    fn validate(&self) -> Result<Format> {
        if !(1..=4096).contains(&self.batch_rows) || !(4096..=921600).contains(&self.batch_bytes) {
            return Err("invalid_batch_limits");
        }
        if self.schema_policy != "block" {
            return Err("invalid_schema_policy");
        }
        Format::parse(&self.format)
    }
}

impl Adapter for Target {
    async fn open(name: &str) -> Result<Self> {
        let (p, v) = profile::named::<Output>("exports", name)?;
        if !profile::identifier(&p.stream) {
            return Err("invalid_stream");
        }
        let profile::Endpoint::Kafka { topic, .. } = &p.endpoint else {
            return Err("profile_kind_mismatch");
        };
        if matches!(topic.as_str(), "." | "..")
            || !topic
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        {
            return Err("invalid_topic");
        }
        let endpoint = serde_json::to_value(&p.endpoint).map_err(|_| "invalid_profile")?;
        let Session::Kafka(kafka, _) = p.endpoint.connect(&v).await? else {
            return Err("invalid_endpoint");
        };
        let store = if let Some(s) = p.mysql {
            let (state, migrate, objects) =
                resolve_storage(&s.state, &s.objects, flowra_security::Mode::Production, &v)
                    .map_err(|_| "invalid_storage")?;
            if migrate {
                return Err("migration_forbidden");
            }
            Some(
                HandleStore::open_storage(&state, objects, false)
                    .await
                    .map_err(|_| "storage_unavailable")?,
            )
        } else {
            None
        };
        Ok(Self {
            db: p.batches.connect(&v).await?,
            kafka,
            stream: p.stream,
            endpoint,
            store,
        })
    }
    async fn run(&mut self, req: NativeRequest) -> Result<Value> {
        let cfg: Config = serde_json::from_value(req.config).map_err(|_| "invalid_config")?;
        let format = cfg.validate()?;
        let stream = &self.stream;
        let contract = if self.store.is_some() { LOG } else { FEED };
        let binding = batch_digest(
            stream,
            &json!([self.endpoint, contract, cfg.format]).to_string(),
        );
        if req.operation == "test" {
            self.kafka
                .get_offset(OffsetAt::Latest)
                .await
                .map_err(|_| "partition_unavailable")?;
            let row = self
                .db
                .query_one(
                    "SELECT binding,sync_id FROM flowra_io.export_heads WHERE stream=$1",
                    &[stream],
                )
                .await
                .map_err(|_| "stream_not_provisioned")?;
            if row
                .get::<_, Option<String>>(0)
                .is_some_and(|s| s != binding)
            {
                return Err("binding_changed");
            }
            return Ok(
                json!({"sink":{"connected":true,"tableExists":true,"mappingMode":"event-v1",
              "destination":format!("{} / {}",self.endpoint["topic"].as_str().unwrap_or_default(),self.endpoint["partition"]),
              "format":cfg.format,"ownerSync":row.get::<_,String>(1),"feedId":stream,"stageVersion":1,"sourceContract":contract,
              "output":{"level":"at_least_once"}}}),
            );
        }
        let handle = req.input["batch"]
            .as_str()
            .filter(|s| valid_handle(s))
            .ok_or("invalid_handle")?;
        if !matches!(req.operation.as_str(), "apply" | "inspect")
            || req.input.as_object().is_none_or(|obj| obj.len() != 1)
        {
            return Err("unsupported_operation");
        }
        if req.operation == "inspect" {
            let row = self
                .db
                .query_one(
                    "SELECT head,pending,seq,binding FROM flowra_io.export_heads WHERE stream=$1",
                    &[stream],
                )
                .await
                .map_err(|_| "stream_not_provisioned")?;
            if row
                .get::<_, Option<String>>(3)
                .is_some_and(|s| s != binding)
            {
                return Err("binding_changed");
            }
            return Ok(
                json!({"sink":{"handle":handle,"schemaStatus":"event","output":{"level":"at_least_once"},
                "alreadyApplied":row.get::<_,Option<String>>(0).as_deref()==Some(handle),
                "pending":row.get::<_,Option<String>>(1).as_deref()==Some(handle),"seq":row.get::<_,i64>(2)}}),
            );
        }
        let fence = TargetFence::from_env()
            .map_err(|_| "invalid_sync_fence")?
            .ok_or("managed_sync_required")?;
        if fence.generation != 1 {
            return Err("event_rebase_unsupported");
        }
        let attempt = i64::try_from(fence.attempt).map_err(|_| "invalid_sync_fence")?;
        let id = format!("{}-g1", fence.sync_id);
        // Reserve a single immutable output before touching Kafka. An unknown outcome
        // can only retry this handle against the same destination and format.
        let tx = self
            .db
            .transaction()
            .await
            .map_err(|_| "ledger_unavailable")?;
        let row=tx.query_one("SELECT head,pending,binding,attempt,seq,result,next_seq,origin FROM flowra_io.export_heads
            WHERE stream=$1 AND sync_id=$2 FOR UPDATE",&[stream,&fence.sync_id]).await.map_err(|_|"stream_owner_mismatch")?;
        let head: Option<String> = row.get(0);
        if row
            .get::<_, Option<String>>(2)
            .is_some_and(|b| b != binding)
        {
            return Err("binding_changed");
        }
        if row.get::<_, i64>(3) > attempt {
            return Err("stale_attempt");
        }
        if head.as_deref() == Some(handle) {
            let mut result: Value = row.get(5);
            result["alreadyApplied"] = json!(true);
            result["applied"] = json!(false);
            return Ok(json!({"sink":result}));
        }
        if row.get::<_, Option<String>>(1).is_some_and(|p| p != handle) {
            return Err("output_pending");
        }
        let seq = row
            .get::<_, i64>(4)
            .checked_add(1)
            .ok_or("sequence_overflow")?;
        let start: i64 = row.get(6);
        let batch = match &self.store {
            Some(store) => {
                let h = store
                    .get_handle(handle)
                    .await
                    .map_err(|_| "source_batch_unavailable")?;
                if h.snapshot_id != id
                    || h.parent != head
                    || h.ddl.iter().any(|d| d.affected_tracked_table)
                {
                    return Err("source_batch_mismatch");
                }
                Batch::Log(Box::new(h))
            }
            None => {
                let body: String = tx
                    .query_one(
                        "SELECT body FROM flowra_io.export_pages WHERE stream=$1",
                        &[stream],
                    )
                    .await
                    .map_err(|_| "page_missing")?
                    .get(0);
                if &batch_digest(stream, &body)[..32] != handle {
                    return Err("corrupt_batch");
                }
                let page: Value = serde_json::from_str(&body).map_err(|_| "corrupt_batch")?;
                if page["snapshotId"] != id
                    || page["parent"] != json!(head)
                    || page["start"] != start
                    || page["source"]["generation"] != 1
                {
                    return Err("source_batch_mismatch");
                }
                Batch::Page(page)
            }
        };
        let (schema, origin) = batch.schema(stream)?;
        if row
            .get::<_, Option<String>>(7)
            .is_some_and(|old| old != origin)
        {
            return Err("schema_changed");
        }
        tx.execute("UPDATE flowra_io.export_heads SET binding=$2,pending=$3,attempt=$4,origin=$5 WHERE stream=$1",
            &[stream,&binding,&handle,&attempt,&origin]).await.map_err(|_|"ledger_failed")?;
        tx.commit().await.map_err(|_| "ledger_failed")?;
        let tx = self
            .db
            .transaction()
            .await
            .map_err(|_| "ledger_unavailable")?;
        tx.query_one("SELECT 1 FROM flowra_io.export_heads WHERE stream=$1 AND pending=$2 AND attempt=$3 AND binding=$4 FOR UPDATE",
            &[stream,&handle,&attempt,&binding]).await.map_err(|_|"stale_attempt")?;
        let encoder = Encoder {
            schema: &schema,
            format,
            input: stream,
            handle,
            sequence: seq,
            time: SystemTime::now(),
        };
        let mut out = Producer::new(&self.kafka, &cfg);
        let next = batch
            .send(&encoder, &mut out, self.store.as_ref(), start)
            .await?;
        out.flush().await?;
        let result = json!({"handle":handle,"parent":head,"table":schema.table,"applied":true,"alreadyApplied":false,"seq":seq,"rows":out.sent,
            "written":out.sent-out.deleted,"deleted":out.deleted,"requests":out.requests,"bytes":out.total,
            "lastOffset":out.last,"output":{"level":"at_least_once"}});
        confirm(tx, stream, handle, seq, next, &result, self.store.is_none()).await?;
        Ok(json!({"sink":result}))
    }
}

async fn confirm(
    tx: Transaction<'_>,
    stream: &str,
    handle: &str,
    seq: i64,
    next: i64,
    result: &Value,
    page: bool,
) -> Result<()> {
    if page
        && tx
            .execute(
                "DELETE FROM flowra_io.export_pages WHERE stream=$1",
                &[&stream],
            )
            .await
            .map_err(|_| "commit_unknown")?
            != 1
    {
        return Err("commit_unknown");
    }
    if tx.execute("UPDATE flowra_io.export_heads SET head=$2,seq=$3,result=$4,next_seq=$5,pending=NULL WHERE stream=$1 AND pending=$2",
        &[&stream,&handle,&seq,result,&next]).await.map_err(|_|"commit_unknown")?!=1{return Err("commit_unknown");}
    tx.commit().await.map_err(|_| "commit_unknown")
}

struct Producer<'a> {
    client: &'a PartitionClient,
    cfg: &'a Config,
    buffer: Vec<Record>,
    bytes: usize,
    sent: u64,
    deleted: u64,
    total: usize,
    requests: usize,
    last: Option<i64>,
}
impl<'a> Producer<'a> {
    fn new(client: &'a PartitionClient, cfg: &'a Config) -> Self {
        Self {
            client,
            cfg,
            buffer: Vec::with_capacity(cfg.batch_rows),
            bytes: 0,
            sent: 0,
            deleted: 0,
            total: 0,
            requests: 0,
            last: None,
        }
    }
    async fn push(&mut self, encoder: &Encoder<'_>, change: Change<'_>) -> Result<()> {
        let deleted = change.after.is_null();
        let records = encoder.encode(change)?;
        if deleted || records.len() == 2 {
            self.deleted += 1;
        }
        for record in records {
            let size = record.approximate_size() + 96;
            if size > self.cfg.batch_bytes {
                return Err("event_too_large");
            }
            if self.bytes + size > self.cfg.batch_bytes || self.buffer.len() == self.cfg.batch_rows
            {
                self.flush().await?;
            }
            self.bytes += size;
            self.buffer.push(record);
        }
        Ok(())
    }
    async fn flush(&mut self) -> Result<()> {
        let count = self.buffer.len();
        if count == 0 {
            return Ok(());
        }
        let offsets = self
            .client
            .produce(std::mem::take(&mut self.buffer), Compression::NoCompression)
            .await
            .map_err(|_| "commit_unknown")?;
        if offsets.len() != count
            || offsets[0] < 0
            || offsets.windows(2).any(|w| w[1] <= w[0])
            || self.last.is_some_and(|last| last >= offsets[0])
        {
            return Err("commit_unknown");
        }
        self.last = offsets.last().copied();
        self.requests += 1;
        self.sent += count as u64;
        self.total += self.bytes;
        self.bytes = 0;
        Ok(())
    }
}

enum Batch {
    Log(Box<SnapshotHandle>),
    Page(Value),
}
impl Batch {
    fn schema(&self, stream: &str) -> Result<(Schema, String)> {
        let (schema, origin) = match self {
            Self::Log(h) => (
                Schema::new(&h.database, &h.table, None, &h.schema)?,
                json!([h.server_uuid, h.database, h.table, h.schema_digest]),
            ),
            Self::Page(p) => {
                let src = &p["source"];
                let text = |k: &str| src[k].as_str().ok_or("invalid_schema");
                (
                    Schema::new(
                        text("database")?,
                        text("table")?,
                        Some(text("namespace")?.into()),
                        &src["columns"],
                    )?,
                    src.clone(),
                )
            }
        };
        Ok((schema, batch_digest(stream, &origin.to_string())))
    }

    async fn send(
        &self,
        e: &Encoder<'_>,
        out: &mut Producer<'_>,
        store: Option<&HandleStore>,
        start: i64,
    ) -> Result<i64> {
        match self {
            Self::Page(page) => {
                let rows = page["rows"]
                    .as_array()
                    .filter(|a| a.len() <= 400)
                    .ok_or("invalid_page")?;
                for (i, row) in rows.iter().enumerate() {
                    let ev = &row["event"];
                    let index = start.checked_add(i as i64).ok_or("offset_overflow")?;
                    if row["seq"] != index
                        || !matches!(
                            (
                                ev["op"].as_str(),
                                ev["before"].is_object(),
                                ev["after"].is_object()
                            ),
                            (Some("SNAPSHOT" | "INSERT"), false, true)
                                | (Some("UPDATE"), true, true)
                                | (Some("DELETE"), true, false)
                        )
                    {
                        return Err("invalid_page");
                    }
                    out.push(
                        e,
                        Change {
                            before: &ev["before"],
                            after: &ev["after"],
                            snapshot: ev["op"] == "SNAPSHOT",
                            index: index as u64,
                            tx: ev["tx"].as_str(),
                            source_ms: None,
                        },
                    )
                    .await?;
                }
                start
                    .checked_add(rows.len() as i64)
                    .ok_or("offset_overflow")
            }
            Self::Log(h) => {
                send_log(h, e, out, store.ok_or("missing_storage")?).await?;
                Ok(start)
            }
        }
    }
}

async fn send_log(
    h: &SnapshotHandle,
    e: &Encoder<'_>,
    out: &mut Producer<'_>,
    store: &HandleStore,
) -> Result<()> {
    let mut base = 0;
    let mut changes = 0;
    if h.parent.is_some() && h.row_count != 0 {
        return Err("invalid_manifest");
    }
    for (kind, chunk) in h
        .shards
        .iter()
        .flat_map(|s| &s.chunks)
        .map(|c| (ObjectKind::Snapshot, c))
        .chain(h.change_chunks.iter().map(|c| (ObjectKind::LogShard, c)))
    {
        if chunk.bytes > 64 * 1024 * 1024 {
            return Err("chunk_too_large");
        }
        let bytes = store
            .read_chunk(kind, chunk)
            .await
            .map_err(|_| "chunk_unavailable")?;
        if bytes.len() as u64 != chunk.bytes {
            return Err("corrupt_batch");
        }
        let mut n = 0;
        for line in bytes.split(|b| *b == b'\n').filter(|line| !line.is_empty()) {
            if kind == ObjectKind::Snapshot {
                let after: Value = serde_json::from_slice(line).map_err(|_| "corrupt_batch")?;
                out.push(
                    e,
                    Change {
                        before: &Value::Null,
                        after: &after,
                        snapshot: true,
                        index: base,
                        tx: None,
                        source_ms: None,
                    },
                )
                .await?;
                base += 1;
            } else {
                let c: RowChange = serde_json::from_slice(line).map_err(|_| "corrupt_batch")?;
                let tx = h
                    .transactions
                    .get(usize::try_from(c.tx).map_err(|_| "invalid_transaction")?)
                    .ok_or("invalid_transaction")?;
                let before = c.before.map(Value::Object).unwrap_or_default();
                let after = c.after.map(Value::Object).unwrap_or_default();
                out.push(
                    e,
                    Change {
                        before: &before,
                        after: &after,
                        snapshot: false,
                        index: base + changes,
                        tx: Some(&tx.xid),
                        source_ms: Some(u64::from(c.timestamp) * 1000),
                    },
                )
                .await?;
                changes += 1;
            }
            n += 1;
        }
        if n != chunk.rows {
            return Err("corrupt_batch");
        }
    }
    if base != h.row_count || changes != h.changes {
        return Err("corrupt_batch");
    }
    Ok(())
}
