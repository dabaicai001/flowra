use super::*;
use tokio_postgres::Transaction;

fn failure(e: tokio_postgres::Error) -> &'static str {
    if e.code().is_some_and(|code| code.code() == "P1024") {
        "staging_quota_exceeded"
    } else {
        "stream_store_unavailable"
    }
}

fn digest(stream: &str, rev: i64, body: &str) -> String {
    let mut hash = Sha256::new();
    hash.update(b"flowra.stream.run@1\0");
    hash.update(stream);
    hash.update(rev.to_be_bytes());
    hash.update(body);
    format!("{:x}", hash.finalize())
}

fn encode(stream: &str, rev: i64, state: &Run) -> Result<(String, String)> {
    let body = serde_json::to_string(state).map_err(|_| "invalid_stream_state")?;
    if body.len() > 16 * 1024 * 1024 {
        return Err("stream_state_full");
    }
    let sum = digest(stream, rev, &body);
    Ok((body, sum))
}

pub async fn initialize(db: &Client, stream: &str, state: &Run) -> Result<()> {
    let (body, sum) = encode(stream, 0, state)?;
    db.execute(
        "INSERT INTO flowra_io.stream_runs(stream,revision,body,digest)
       VALUES($1,0,$2,$3) ON CONFLICT DO NOTHING",
        &[&stream, &body, &sum],
    )
    .await
    .map_err(failure)?;
    Ok(())
}

pub async fn claim(db: &Client, stream: &str, epoch: i64, unit: u8) -> Result<()> {
    // Session-scoped lock. A killed process releases the assignment. The
    // versioned row below is the final fence even across DB failover.
    let key = format!("flowra.stream:{stream}:{epoch}:{unit}");
    let granted: bool = db
        .query_one(
            "SELECT pg_try_advisory_lock(hashtextextended($1,0))",
            &[&key],
        )
        .await
        .map_err(failure)?
        .get(0);
    if !granted {
        return Err("stream_unit_busy");
    }
    Ok(())
}

pub async fn load(db: &Client, stream: &str, seen: i64) -> Result<Option<(i64, Run)>> {
    let Some(row) = db
        .query_opt(
            "SELECT revision,body,digest FROM flowra_io.stream_runs
        WHERE stream=$1 AND revision<>$2",
            &[&stream, &seen],
        )
        .await
        .map_err(failure)?
    else {
        if seen < 0 {
            return Err("stream_not_found");
        }
        return Ok(None);
    };
    let revision: i64 = row.get(0);
    let body: &str = row.get(1);
    if revision < seen || digest(stream, revision, body) != row.get::<_, &str>(2) {
        return Err("stream_corrupt");
    }
    let run: Run = serde_json::from_str(body).map_err(|_| "stream_corrupt")?;
    if run.units == 0
        || run.states.len() != usize::from(run.units)
        || run.parts.len() != run.states.len()
        || run.version != 1
        || run.page.len() > 100
        || run.next < 0
        || run.sent < 0
        || run.epoch < 1
    {
        return Err("stream_corrupt");
    }
    Ok(Some((revision, run)))
}

async fn stage(
    tx: &Transaction<'_>,
    stream: &str,
    sent: i64,
    events: Vec<Value>,
) -> Result<String> {
    let first = sent
        .checked_sub(events.len() as i64)
        .ok_or("offset_overflow")?;
    let rows: Vec<_> = events
        .into_iter()
        .enumerate()
        .map(|(i, e)| json!({"seq":first+i as i64,"event":e}))
        .collect();
    let body = serde_json::to_string(&rows).map_err(|_| "invalid_batch")?;
    if body.len() > 4 * 1024 * 1024 || rows.len() > 500 {
        return Err("output_capacity");
    }
    let sum = batch_digest(stream, &body);
    let handle = &sum[..32];
    tx.execute(
        "INSERT INTO flowra_io.batches(stream,handle,digest,body) VALUES($1,$2,$3,$4)",
        &[&stream, &handle, &sum, &body],
    )
    .await
    .map_err(failure)?;
    tx.execute("INSERT INTO flowra_io.stream_outputs(stream,first_seq,next_seq,handle) VALUES($1,$2,$3,$4)",
        &[&stream,&first,&sent,&handle]).await.map_err(failure)?;
    Ok(handle.into())
}

pub async fn save(
    db: &mut Client,
    stream: &str,
    revision: i64,
    state: &Run,
    events: Vec<Value>,
) -> Result<bool> {
    let rev = revision.checked_add(1).ok_or("revision_overflow")?;
    let (body, sum) = encode(stream, rev, state)?;
    let tx = db.transaction().await.map_err(failure)?;
    let changed = tx
        .execute(
            "UPDATE flowra_io.stream_runs SET revision=revision+1,body=$3,digest=$4,
            changed_at=clock_timestamp() WHERE stream=$1 AND revision=$2",
            &[&stream, &revision, &body, &sum],
        )
        .await
        .map_err(failure)?;
    if changed == 0 {
        tx.rollback().await.map_err(failure)?;
        return Ok(false);
    }
    if !events.is_empty() {
        stage(&tx, stream, state.sent, events).await?;
    }
    tx.commit().await.map_err(|_| "stream_commit_unknown")?;
    Ok(true)
}
