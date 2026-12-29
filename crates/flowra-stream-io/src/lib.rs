//! Native single-partition input and immutable batch delivery adapters.
use base64::{Engine, engine::general_purpose::STANDARD};
use flowra_native_sdk::{NativePlugin, NativeRequest, PluginError};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::time::Duration;
use tokio_postgres::Client;
pub mod export;
mod profile;
pub mod settle;
mod worker;
pub use worker::StreamWorker;
type Result<T> = std::result::Result<T, &'static str>;

enum Session {
    Kafka(Box<rskafka::client::partition::PartitionClient>, i32),
    Postgres(Client),
    Doris {
        client: reqwest::Client,
        url: String,
        user: String,
        password: String,
    },
}

struct Connected {
    name: String,
    stream: String,
    batches: Option<Client>,
    session: Session,
}

/// One distinct executable per signed permission. Never infer the side from
/// the requested operation or allow a source process to acquire sink credentials.
pub struct Connector<const KIND: u8> {
    rt: tokio::runtime::Runtime,
    connection: Option<Connected>,
}
pub type Kafka = Connector<1>;
pub type Postgres = Connector<2>;
pub type Doris = Connector<3>;

impl<const KIND: u8> NativePlugin for Connector<KIND> {
    fn create() -> std::result::Result<Self, PluginError> {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|_| PluginError::new("runtime_unavailable"))?;
        Ok(Self {
            rt,
            connection: None,
        })
    }
    fn handle(&mut self, req: NativeRequest) -> std::result::Result<Value, PluginError> {
        let connection = &mut self.connection;
        let outcome = self.rt.block_on(async {
            tokio::time::timeout(Duration::from_secs(35), run::<KIND>(connection, req))
                .await
                .unwrap_or(Err("connector_timeout"))
        });
        if outcome.is_err() {
            *connection = None;
        }
        outcome.map_err(PluginError::new)
    }
}

async fn run<const KIND: u8>(slot: &mut Option<Connected>, req: NativeRequest) -> Result<Value> {
    let name = req.config["profile"]
        .as_str()
        .filter(|v| profile::identifier(v))
        .ok_or("invalid_profile")?;
    let (profile, vault) = profile::profile(name)?;
    use profile::Endpoint;
    if !matches!(
        (KIND, &profile.endpoint),
        (1, Endpoint::Kafka { .. }) | (2, Endpoint::Postgres { .. }) | (3, Endpoint::Doris { .. })
    ) {
        return Err("profile_kind_mismatch");
    }
    if req.operation == "discover" && KIND != 3 {
        return Ok(
            json!({"schema":[{"name":"seq","type":"integer"},{"name":"event","type":"object"}]}),
        );
    }
    if slot.as_ref().is_none_or(|s| s.name != name) {
        *slot = Some(Connected {
            name: name.into(),
            stream: profile.stream.clone(),
            session: profile.endpoint.connect(&vault).await?,
            batches: None,
        });
    }
    let c = slot.as_mut().ok_or("session_unavailable")?;
    if c.stream != profile.stream {
        return Err("stream_changed");
    }
    let snapshot = req.operation == "snapshot";
    if matches!(req.operation.as_str(), "read" | "snapshot") && KIND != 3 {
        if req.input.get("rangePlan").is_some() {
            return Err("unsupported_range");
        }
        let start = match req.input.get("offset").or(req.config.get("offset")) {
            Some(n) => n.as_i64().filter(|v| *v >= 0).ok_or("invalid_offset")?,
            None => return Err("offset_required"),
        };
        let limit = match req.input.get("limit") {
            Some(n) => n
                .as_u64()
                .filter(|n| (1..=100).contains(n))
                .ok_or("invalid_limit")?,
            None => {
                if snapshot {
                    500
                } else {
                    10
                }
            }
        };
        let page = c.session.page(start, limit as usize).await?;
        let next = start
            .checked_add(page.len() as i64)
            .ok_or("offset_overflow")?;
        if !snapshot {
            return Ok(json!({"records":page,"next":next,"done":false}));
        }
        if page.is_empty() {
            return Ok(json!({"snapshot":{"idle":true,"next":start}}));
        }
        let pool = connect_batches(c, &profile, &vault).await?;
        let body = serde_json::to_string(&page).map_err(|_| "invalid_batch")?;
        if body.len() > 4 * 1024 * 1024 {
            return Err("batch_too_large");
        }
        let digest = batch_digest(&profile.stream, &body);
        let handle = &digest[..32];
        let inserted=pool.execute("INSERT INTO flowra_io.batches(stream,handle,digest,body) VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING",
            &[&profile.stream,&handle,&digest,&body]).await.map_err(|_|"staging_failed")?;
        if inserted == 0 {
            let original = pool
                .query_opt(
                    "SELECT digest FROM flowra_io.batches WHERE stream=$1 AND handle=$2",
                    &[&profile.stream, &handle],
                )
                .await
                .map_err(|_| "staging_failed")?;
            if original.is_none_or(|r| r.get::<_, String>(0) != digest) {
                return Err("batch_conflict");
            }
        }
        return Ok(
            json!({"snapshot":{"handle":handle,"digest":digest,"offset":start,"next":next,"rows":page.len()}}),
        );
    }
    if KIND != 3 || req.config["schema_policy"] != "block" {
        return Err("unsupported_operation");
    }
    let op = req.operation.as_str();
    if !matches!(op, "inspect" | "apply") || req.input.get("requireEmpty").is_some() {
        return Err("unsupported_operation");
    }
    let handle = req.input["batch"]
        .as_str()
        .filter(|v| v.len() == 32 && v.bytes().all(|b| b.is_ascii_hexdigit()))
        .ok_or("invalid_handle")?;
    let pool = connect_batches(c, &profile, &vault).await?;
    let row=pool.query_opt("SELECT digest,body FROM flowra_io.batches WHERE stream=$1 AND handle=$2 AND octet_length(body)<=4194304",&[&profile.stream,&handle]).await.map_err(|_|"staging_failed")?.ok_or("unknown_batch")?;
    let body: String = row.try_get(1).map_err(|_| "invalid_batch")?;
    let digest = batch_digest(&profile.stream, &body);
    if &digest[..32] != handle
        || row.try_get::<_, String>(0).map_err(|_| "invalid_batch")? != digest
    {
        return Err("corrupt_batch");
    }
    let rows: Vec<Value> = serde_json::from_str(&body).map_err(|_| "corrupt_batch")?;
    if rows.is_empty()
        || rows.len() > 500
        || rows
            .iter()
            .any(|r| !r["event"].is_object() || !r["seq"].is_i64())
    {
        return Err("invalid_batch");
    }
    let mut sink = json!({"handle":handle,"output":{"level":"at_least_once"},"rows":rows.len(),"schemaStatus":"unverified"});
    if op == "apply" {
        let Session::Doris {
            client,
            url,
            user,
            password,
        } = &c.session
        else {
            return Err("wrong_endpoint");
        };
        let label = format!("flowra_{digest}");
        let mut response = client
            .put(url)
            .basic_auth(user, Some(password))
            .header("label", &label)
            .header("format", "json")
            .header("strip_outer_array", "true")
            .header("strict_mode", "true")
            .header("max_filter_ratio", "0")
            .header("Expect", "100-continue")
            .body(body)
            .send()
            .await
            .map_err(|_| "commit_unknown")?;
        if !response.status().is_success() {
            return Err("commit_unknown");
        }
        let mut reply = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| "commit_unknown")? {
            if reply.len() + chunk.len() > 65536 {
                return Err("commit_unknown");
            }
            reply.extend_from_slice(&chunk);
        }
        verify_load(
            &serde_json::from_slice(&reply).map_err(|_| "commit_unknown")?,
            &label,
            rows.len(),
        )?;
        sink["applied"] = json!(true);
        sink["alreadyApplied"] = json!(false);
    }
    Ok(json!({"sink":sink}))
}

fn batch_digest(stream: &str, body: &str) -> String {
    let mut hash = Sha256::new();
    hash.update(b"flowra.stream.batch@1\0");
    hash.update(stream);
    hash.update([0]);
    hash.update(body);
    format!("{:x}", hash.finalize())
}

fn verify_load(reply: &Value, label: &str, rows: usize) -> Result<()> {
    if reply["Label"] != label || reply["Status"] != "Success" {
        return Err("commit_unknown");
    }
    if reply["NumberTotalRows"] != rows
        || reply["NumberLoadedRows"] != rows
        || reply["NumberFilteredRows"] != 0
        || reply["NumberUnselectedRows"] != 0
    {
        return Err("partial_load");
    }
    Ok(())
}

async fn connect_batches<'a>(
    c: &'a mut Connected,
    p: &profile::Profile,
    vault: &flowra_security::vault::SecretVault,
) -> Result<&'a Client> {
    if c.batches.is_none() {
        c.batches = Some(p.batches.connect(vault).await?)
    }
    c.batches.as_ref().ok_or("staging_unavailable")
}

impl Session {
    async fn page(&self, start: i64, limit: usize) -> Result<Vec<Value>> {
        self.page_for(start, limit, None).await
    }
    async fn page_for(
        &self,
        start: i64,
        limit: usize,
        generation: Option<i64>,
    ) -> Result<Vec<Value>> {
        match self {
            Self::Kafka(client, partition) => {
                use rskafka::client::partition::OffsetAt;
                let floor = client
                    .get_offset(OffsetAt::Earliest)
                    .await
                    .map_err(|_| "broker_unavailable")?;
                let high = client
                    .get_offset(OffsetAt::Latest)
                    .await
                    .map_err(|_| "broker_unavailable")?;
                if start < floor || start > high {
                    return Err("offset_gap");
                }
                let (records, head) = client
                    .fetch_records(start, 1..1048576, 500)
                    .await
                    .map_err(|_| "fetch_failed")?;
                if head < start || (head > start && records.is_empty()) {
                    return Err("offset_gap");
                }
                let mut rows = Vec::new();
                for r in records.into_iter().take(limit) {
                    if Some(r.offset) != start.checked_add(rows.len() as i64) {
                        return Err("offset_gap");
                    }
                    let msg = r.record;
                    let value = msg.value.map(|bytes| STANDARD.encode(bytes));
                    let key = msg.key.map(|bytes| STANDARD.encode(bytes));
                    let headers: std::collections::BTreeMap<_, _> = msg
                        .headers
                        .into_iter()
                        .map(|(k, v)| (k, STANDARD.encode(v)))
                        .collect();
                    rows.push(json!({"seq":r.offset,"event":{"partition":partition,"timestamp":msg.timestamp.timestamp_millis(),
                        "keyBase64":key,"tombstone":value.is_none(),"valueBase64":value,"headersBase64":headers}}));
                }
                Ok(rows)
            }
            Self::Postgres(db) => {
                // One MVCC statement reads the guard, floor, high watermark and ordered changes.
                let rows=db.query("SELECT g.valid, g.floor_seq, g.next_seq, r.seq, r.event, (to_jsonb(g)->>'generation')::bigint
                    FROM flowra_cdc.status g LEFT JOIN LATERAL (
                        SELECT seq,event FROM flowra_cdc.changes WHERE seq >= $1 ORDER BY seq LIMIT $2
                    ) r ON true ORDER BY r.seq",&[&start,&(limit as i64)]).await.map_err(|_|"feed_unavailable")?;
                let mut page = Vec::new();
                let mut head = None;
                for row in rows {
                    if row.try_get::<_, Option<bool>>(0).ok().flatten() != Some(true) {
                        return Err("schema_changed");
                    }
                    if let Some(expected) = generation
                        && row.try_get::<_, Option<i64>>(5).ok().flatten() != Some(expected)
                    {
                        return Err("source_generation_changed");
                    }
                    let floor: i64 = row.try_get(1).map_err(|_| "feed_invalid")?;
                    let end: i64 = row.try_get(2).map_err(|_| "feed_invalid")?;
                    if start < floor || start > end {
                        return Err("offset_gap");
                    }
                    head = Some(end);
                    if let Some(seq) = row
                        .try_get::<_, Option<i64>>(3)
                        .map_err(|_| "feed_invalid")?
                    {
                        if Some(seq) != start.checked_add(page.len() as i64) || seq >= end {
                            return Err("offset_gap");
                        }
                        let event: Value = row.try_get(4).map_err(|_| "feed_invalid")?;
                        page.push(json!({"seq":seq,"event":event}));
                    }
                }
                let head = head.ok_or("feed_invalid")?;
                if page.len() as i64 != (head - start).min(limit as i64) {
                    return Err("offset_gap");
                }
                Ok(page)
            }
            _ => Err("invalid_source"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filtered_unselected_unknown_and_wrong_label_never_confirm() {
        let mut ok = json!({"Label":"test","Status":"Success","NumberTotalRows":5,"NumberLoadedRows":5,
            "NumberFilteredRows":0,"NumberUnselectedRows":0});
        assert!(verify_load(&ok, "test", 5).is_ok());
        for field in [
            "NumberTotalRows",
            "NumberLoadedRows",
            "NumberFilteredRows",
            "NumberUnselectedRows",
        ] {
            let mut failed = ok.clone();
            failed[field] = json!(1);
            assert_eq!(verify_load(&failed, "test", 5), Err("partial_load"));
        }
        assert!(verify_load(&ok, "other", 5).is_err());
        for status in ["Label Already Exists", "Publish Timeout", "Fail"] {
            ok["Status"] = json!(status);
            assert_eq!(verify_load(&ok, "test", 5), Err("commit_unknown"));
        }
        assert_ne!(batch_digest("a", "[]"), batch_digest("b", "[]"));
    }
}
