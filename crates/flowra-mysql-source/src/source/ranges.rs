//! P07 split snapshot. Workers exchange immutable references only. Neither
//! a plan nor a range part is a source handle accepted by the sink.

use super::*;
use serde::{Deserialize, Serialize};

const VERSION: u8 = 1;
const MAX_RANGES: u32 = 16;
const MAX_MANIFEST_BYTES: usize = 1024 * 1024;

#[derive(Deserialize)]
#[serde(tag = "stage", rename_all = "snake_case", deny_unknown_fields)]
enum Stage {
    Plan {
        version: u8,
        count: u32,
    },
    Read {
        version: u8,
        plan: Json,
        index: u32,
    },
    Merge {
        version: u8,
        plan: Json,
        parts: Vec<String>,
    },
}

impl Stage {
    fn parse(value: &Json, limits: &Limits) -> Result<Self, PluginError> {
        let stage: Stage = serde_json::from_value(value.clone())
            .map_err(|_| PluginError::at("invalid_range_plan", "/input/rangePlan"))?;
        let (version, width) = match &stage {
            Self::Plan { version, count } => (*version, *count),
            Self::Read { version, index, .. } => (*version, index.saturating_add(1)),
            Self::Merge { version, parts, .. } => (*version, parts.len() as u32),
        };
        if version != VERSION {
            return Err(err("range_version_unsupported"));
        }
        if !(1..=MAX_RANGES.min(limits.max_shards)).contains(&width) {
            return Err(err("invalid_range_count"));
        }
        Ok(stage)
    }
}

// Cuts are decimal strings so unsigned BIGINT survives the management API
// and browser round trips without precision loss.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Plan {
    version: u8,
    snapshot_id: String,
    database: String,
    table: String,
    schema_digest: String,
    server_uuid: String,
    limits_digest: String,
    low: BinlogPosition,
    cuts: Vec<String>,
    count: u32,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Part {
    plan_digest: String,
    shard: ShardManifest,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    producer: Option<String>,
}

fn limits_digest(limits: &Limits) -> Result<String, PluginError> {
    let bytes = serde_json::to_vec(limits).map_err(|_| err("invalid_limits"))?;
    Ok(flowra_store::sha256_hex(&bytes))
}

async fn publish<T: Serialize>(store: &HandleStore, body: &T) -> Result<String, PluginError> {
    let bytes = serde_json::to_vec(body).map_err(|_| err("range_manifest_invalid"))?;
    if bytes.len() > MAX_MANIFEST_BYTES {
        return Err(err("range_manifest_too_large"));
    }
    Ok(store
        .put_object(ObjectKind::Checkpoint, &bytes)
        .await?
        .digest)
}

async fn fetch<T: DeserializeOwned>(store: &HandleStore, digest: &str) -> Result<T, PluginError> {
    flowra_store::validate_digest(digest).map_err(|_| err("range_manifest_invalid"))?;
    let bytes = store.get_object(ObjectKind::Checkpoint, digest).await?;
    if bytes.len() > MAX_MANIFEST_BYTES {
        return Err(err("range_manifest_too_large"));
    }
    serde_json::from_slice(&bytes).map_err(|_| err("range_manifest_invalid"))
}

// Walk adjacent rank intervals in a single planning view. Each probe skips
// only its own slice, avoiding both arithmetic on extreme keys and an O(n*k)
// scan for k independently planned offsets. Ranges include both open tails.
async fn balanced_cuts(
    conn: &mut Conn,
    schema: &TableSchema,
    requested: u32,
    limits: &Limits,
) -> Result<Vec<String>, PluginError> {
    let table = quote_table(&schema.database, &schema.table)?;
    let key = format!("`{}`", schema.key.name);
    let mut options = TxOpts::default();
    options
        .with_isolation_level(IsolationLevel::RepeatableRead)
        .with_readonly(true);
    let mut tx = conn.start_transaction(options).await.map_err(mysql_error)?;
    let rows: u64 = tx
        .query_first(format!("SELECT COUNT(*) FROM {table}"))
        .await
        .map_err(mysql_error)?
        .ok_or_else(|| err("snapshot_incomplete"))?;
    if limits.snapshot_max_rows > 0 && rows > limits.snapshot_max_rows {
        return Err(err("snapshot_quota_exceeded"));
    }
    let count = rows.clamp(1, u64::from(requested));
    let mut previous: Option<Pk> = None;
    let mut cuts = Vec::with_capacity(count as usize - 1);
    let select = format!("SELECT {key} FROM {table}");
    let order = format!("ORDER BY {key} LIMIT ?,1");
    let next = format!("{select} WHERE {key} >= ? {order}");
    for index in 0..count - 1 {
        let offset = rows / count + u64::from(index < rows % count);
        let result: Option<Row> = match previous {
            None => tx.exec_first(format!("{select} {order}"), (offset,)).await,
            Some(start) => tx.exec_first(&next, (start.to_mysql(), offset)).await,
        }
        .map_err(mysql_error)?;
        let key = result
            .as_ref()
            .and_then(|row| row.as_ref(0))
            .ok_or_else(|| err("invalid_primary_key"))?;
        let cut = Pk::from_mysql(key, schema.key.unsigned)?;
        if previous.is_some_and(|start| cut <= start) {
            return Err(err("snapshot_order_violation"));
        }
        previous = Some(cut);
        cuts.push(pk_text(cut));
    }
    tx.rollback().await.map_err(mysql_error)?;
    Ok(cuts)
}

impl Plan {
    fn reference(&self, digest: &str) -> Json {
        json!({
            "version": self.version, "digest": digest, "count": self.count,
            "low": self.low, "cuts": self.cuts, "schemaDigest": self.schema_digest,
            "serverUuid": self.server_uuid,
        })
    }

    fn validate(
        &self,
        schema: &TableSchema,
        pre: &Preflight,
        id: &str,
        limits: &Limits,
    ) -> Result<Vec<Pk>, PluginError> {
        if self.server_uuid != pre.server_uuid {
            return Err(err("source_identity_mismatch"));
        }
        if self.schema_digest != schema.digest {
            return Err(err("schema_changed"));
        }
        if self.version != VERSION
            || self.snapshot_id != id
            || self.database != schema.database
            || self.table != schema.table
            || self.limits_digest != limits_digest(limits)?
            || !(1..=MAX_RANGES.min(limits.max_shards)).contains(&self.count)
            || self.cuts.len() + 1 != self.count as usize
        {
            return Err(err("range_plan_mismatch"));
        }
        let cuts = self
            .cuts
            .iter()
            .map(|cut| parse_pk_text(cut, schema.key.unsigned))
            .collect::<Result<Vec<_>, _>>()?;
        if cuts.windows(2).any(|pair| pair[0] >= pair[1]) {
            return Err(err("range_plan_mismatch"));
        }
        Ok(cuts)
    }
}

// Serde's untagged Pk resolves small positive numbers as signed. Recover
// the declared key type before checking ranges, including unsigned MAX.
fn verify_part(
    part: &mut Part,
    digest: &str,
    index: usize,
    cuts: &[Pk],
    unsigned: bool,
) -> Result<(), PluginError> {
    let shard = &mut part.shard;
    if part.plan_digest != digest || shard.index as usize != index || index > cuts.len() {
        return Err(err("range_part_mismatch"));
    }
    let mut rows = 0_u64;
    let mut bytes = 0_u64;
    for chunk in &shard.chunks {
        if chunk.rows == 0
            || chunk.bytes == 0
            || flowra_store::validate_digest(&chunk.digest).is_err()
        {
            return Err(err("range_manifest_invalid"));
        }
        rows = rows
            .checked_add(chunk.rows)
            .ok_or_else(|| err("range_manifest_invalid"))?;
        bytes = bytes
            .checked_add(chunk.bytes)
            .ok_or_else(|| err("range_manifest_invalid"))?;
    }
    if rows != shard.rows || bytes != shard.bytes {
        return Err(err("range_manifest_invalid"));
    }
    match (shard.first_key, shard.last_key) {
        (None, None) if rows == 0 => Ok(()),
        (Some(first), Some(last)) if rows > 0 => {
            let first = Pk::from_json(&first.to_json(), unsigned)?;
            let last = Pk::from_json(&last.to_json(), unsigned)?;
            if first > last
                || (first == last) != (rows == 1)
                || (index > 0 && first < cuts[index - 1])
                || cuts.get(index).is_some_and(|end| last >= *end)
            {
                return Err(err("snapshot_range_violation"));
            }
            shard.first_key = Some(first);
            shard.last_key = Some(last);
            Ok(())
        }
        _ => Err(err("range_manifest_invalid")),
    }
}

impl Connector {
    /// Versioned three-stage base. A successful merge is the only stage
    /// returning an ordinary CDC handle that can advance a checkpoint.
    pub async fn range_snapshot(
        &self,
        table: &str,
        snapshot_id: &str,
        request: &Json,
        limits: &Limits,
    ) -> Result<Json, PluginError> {
        limits.validate()?;
        if !(1..=64).contains(&snapshot_id.len()) {
            return Err(PluginError::at("invalid_snapshot_id", "/input/snapshotId"));
        }
        let stage = Stage::parse(request, limits)?;
        let mut conn = self.connection().await?;
        let pre = preflight(&mut conn, limits, true).await?;
        let schema = describe(&mut conn, &self.profile.mysql.database, table, true).await?;
        let reference = match &stage {
            Stage::Plan { count, .. } => {
                let cuts = balanced_cuts(&mut conn, &schema, *count, limits).await?;
                // Freeze commits only for the low watermark. Reads and
                // scheduling never occur under the global read lock.
                snapshot_lock(&mut conn).await?;
                let low = get_position(&mut conn).await;
                conn.query_drop("UNLOCK TABLES")
                    .await
                    .map_err(mysql_error)?;
                let plan = Plan {
                    version: VERSION,
                    snapshot_id: snapshot_id.into(),
                    database: schema.database,
                    table: schema.table,
                    schema_digest: schema.digest,
                    server_uuid: pre.server_uuid,
                    limits_digest: limits_digest(limits)?,
                    low: low?,
                    count: cuts.len() as u32 + 1,
                    cuts,
                };
                let digest = publish(&self.store, &plan).await?;
                return Ok(json!({"snapshot":{"plan":plan.reference(&digest)}}));
            }
            Stage::Read { plan, .. } | Stage::Merge { plan, .. } => plan,
        };
        let digest = reference["digest"]
            .as_str()
            .ok_or_else(|| err("range_plan_mismatch"))?
            .to_owned();
        let plan: Plan = fetch(&self.store, &digest).await?;
        if plan.reference(&digest) != *reference {
            return Err(err("range_plan_mismatch"));
        }
        let cuts = plan.validate(&schema, &pre, snapshot_id, limits)?;
        match stage {
            Stage::Read { index, .. } => {
                if index >= plan.count {
                    return Err(err("invalid_range_index"));
                }
                let quoted = quote_table(&schema.database, table)?;
                // All keyset pages of a range must share one read view.
                let mut options = TxOpts::default();
                options
                    .with_isolation_level(IsolationLevel::RepeatableRead)
                    .with_readonly(true);
                let mut tx = conn.start_transaction(options).await.map_err(mysql_error)?;
                let shard = read_shard(
                    &mut tx,
                    &self.store,
                    &quoted,
                    &schema,
                    &cuts,
                    index,
                    limits,
                    &AtomicU64::new(0),
                    &AtomicU64::new(0),
                )
                .await?;
                tx.rollback().await.map_err(mysql_error)?;
                let part = Part {
                    plan_digest: digest,
                    shard,
                    producer: self.store.producer(),
                };
                Ok(json!({"snapshot":{"part":publish(&self.store, &part).await?}}))
            }
            Stage::Merge { parts, .. } => {
                if parts.len() != plan.count as usize {
                    return Err(err("snapshot_incomplete"));
                }
                let mut producers = Vec::with_capacity(parts.len());
                let mut shards = Vec::with_capacity(parts.len());
                let (mut rows, mut bytes, mut objects) = (0_u64, 0_u64, 0_usize);
                for (index, key) in parts.iter().enumerate() {
                    let mut part: Part = fetch(&self.store, key).await?;
                    verify_part(&mut part, &digest, index, &cuts, schema.key.unsigned)?;
                    rows = rows
                        .checked_add(part.shard.rows)
                        .ok_or_else(|| err("snapshot_quota_exceeded"))?;
                    bytes = bytes
                        .checked_add(part.shard.bytes)
                        .ok_or_else(|| err("snapshot_quota_exceeded"))?;
                    if (limits.snapshot_max_rows > 0 && rows > limits.snapshot_max_rows)
                        || (limits.snapshot_max_bytes > 0 && bytes > limits.snapshot_max_bytes)
                    {
                        return Err(err("snapshot_quota_exceeded"));
                    }
                    objects += part.shard.chunks.len();
                    if objects > limits.max_manifest_objects {
                        return Err(err("manifest_object_limit_exceeded"));
                    }
                    shards.push(part.shard);
                    producers.push(part.producer);
                }
                let high = get_position(&mut conn).await?;
                let batch = binlog::replay_window(
                    &self.store,
                    &schema,
                    limits,
                    &plan.low,
                    &high,
                    &self.pool,
                    true,
                )
                .await?;
                if batch.position.as_ref() != Some(&high) {
                    return Err(err("range_replay_incomplete"));
                }
                if batch.chunks.len() + objects > limits.max_manifest_objects {
                    return Err(err("manifest_object_limit_exceeded"));
                }
                let handle = SnapshotHandle {
                    protocol: PROTOCOL.into(),
                    kind: HandleKind::Cdc,
                    handle: String::new(),
                    snapshot_id: snapshot_id.into(),
                    parent: None,
                    schema: schema.schema_json(),
                    database: schema.database,
                    table: schema.table,
                    schema_digest: schema.digest,
                    server_uuid: pre.server_uuid,
                    plan_digest: digest,
                    cuts,
                    low: plan.low,
                    position: high,
                    row_count: rows,
                    shard_count: plan.count.into(),
                    shards,
                    merged: Some(binlog::stats(&batch)),
                    change_chunks: batch.chunks,
                    transactions: batch.transactions,
                    changes: batch.changes,
                    ddl: batch.ddl,
                };
                let handle = self
                    .store
                    .put_handle_with_producers(handle, producers)
                    .await?;
                Ok(snapshot_result(&handle, true))
            }
            Stage::Plan { .. } => unreachable!(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn protocol_checks_stage_shape_version_and_configured_width() {
        let limits = Limits {
            max_shards: 4,
            ..Limits::default()
        };
        assert!(Stage::parse(&json!({"stage":"plan","version":1,"count":4}), &limits).is_ok());
        for value in [
            json!({"stage":"plan","version":2,"count":4}),
            json!({"stage":"plan","version":1,"count":0}),
            json!({"stage":"plan","version":1,"count":5}),
            json!({"stage":"plan","version":1,"count":2,"extra":true}),
            json!({"stage":"read","version":1,"plan":{},"index":4}),
            json!({"stage":"merge","version":1,"plan":{},"parts":[]}),
        ] {
            assert!(Stage::parse(&value, &limits).is_err(), "{value}");
        }
    }

    #[test]
    fn unsigned_cut_round_trip_and_ordered_manifest_validation() {
        let mut part = Part {
            plan_digest: "plan".into(),
            producer: None,
            shard: ShardManifest {
                index: 1,
                first_key: Some(Pk::Signed(1)),
                last_key: Some(Pk::Unsigned(u64::MAX)),
                rows: 2,
                bytes: 16,
                chunks: vec![ObjectRef {
                    codec: None,
                    stage: None,
                    digest: "a".repeat(64),
                    rows: 2,
                    bytes: 16,
                }],
            },
        };
        let cuts = [Pk::Unsigned(1)];
        verify_part(&mut part, "plan", 1, &cuts, true).unwrap();
        assert_eq!(part.shard.first_key, Some(Pk::Unsigned(1)));
        assert!(verify_part(&mut part, "other", 1, &cuts, true).is_err());
        assert!(verify_part(&mut part, "plan", 0, &cuts, true).is_err());
        part.shard.first_key = Some(Pk::Unsigned(0));
        assert_eq!(
            verify_part(&mut part, "plan", 1, &cuts, true)
                .unwrap_err()
                .code,
            "snapshot_range_violation"
        );
        part.shard.first_key = Some(Pk::Unsigned(1));
        part.shard.bytes = 20;
        assert_eq!(
            verify_part(&mut part, "plan", 1, &cuts, true)
                .unwrap_err()
                .code,
            "range_manifest_invalid"
        );
        part.shard = ShardManifest {
            index: 0,
            first_key: None,
            last_key: None,
            rows: 0,
            bytes: 0,
            chunks: vec![],
        };
        verify_part(&mut part, "plan", 0, &cuts, true).unwrap();
    }
}
