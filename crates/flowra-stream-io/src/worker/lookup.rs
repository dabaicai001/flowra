//! Worker-local allowlist. No table name, SELECT expression or DSN comes from the plan.
use super::*;
use flowra_security::vault::SecretVault;
use std::time::Instant;
use tokio_postgres::Statement;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Dimension {
    source: profile::Database,
    schema: String,
    table: String,
    keys: Vec<String>,
    columns: Vec<String>,
    timeout_ms: u64,
    queries_per_second: u32,
}

#[derive(Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Metrics {
    pub queries: u64,
    pub hits: u64,
    pub errors: u64,
    pub timeouts: u64,
    pub latency_us: u64,
}

pub(super) struct Reader {
    alias: String,
    client: Client,
    stmt: Statement,
    fields: Vec<String>,
    timeout: Duration,
    spacing: Duration,
    next: Instant,
    pub metrics: Metrics,
}

impl Dimension {
    fn query(&self) -> Result<String> {
        if !profile::identifier(&self.schema)
            || !profile::identifier(&self.table)
            || !(1..=8).contains(&self.keys.len())
            || !(1..=64).contains(&self.columns.len())
            || !(1..=15000).contains(&self.timeout_ms)
            || !(1..=10000).contains(&self.queries_per_second)
            || self.keys.iter().any(|k| !self.columns.contains(k))
            || self.columns.iter().any(|k| !profile::identifier(k))
            || self
                .columns
                .iter()
                .collect::<std::collections::BTreeSet<_>>()
                .len()
                != self.columns.len()
        {
            return Err("invalid_lookup_policy");
        }
        let table = format!(r#""{}"."{}""#, self.schema, self.table);
        let selected = self
            .columns
            .iter()
            .map(|k| format!(r#"d."{k}""#))
            .collect::<Vec<_>>()
            .join(",");
        let predicate = self
            .keys
            .iter()
            .map(|k| format!(r#"d."{k}"=q."{k}""#))
            .collect::<Vec<_>>()
            .join(" AND ");
        // Typed keys permit index scans. Never send an unbounded row to the client.
        Ok(format!(
            "SELECT CASE WHEN pg_column_size(v)<=65536 AND octet_length(to_jsonb(v)::text)<=65536 THEN to_jsonb(v) END FROM (SELECT {selected} FROM {table} d CROSS JOIN jsonb_populate_record(NULL::{table},$1::jsonb) q WHERE {predicate} LIMIT 2) v"
        ))
    }

    pub async fn connect(self, alias: String, vault: &SecretVault, keys: &Value) -> Result<Reader> {
        if json!(self.keys) != *keys {
            return Err("lookup_key_mismatch");
        }
        let sql = self.query()?;
        let timeout = Duration::from_millis(self.timeout_ms);
        let (client, stmt) = tokio::time::timeout(timeout, async {
            let client = self.source.connect(vault).await?;
            client
                .batch_execute(&format!(
                    "SET default_transaction_read_only=on; SET statement_timeout={}",
                    self.timeout_ms
                ))
                .await
                .map_err(|_| "lookup_setup_failed")?;
            let stmt = client
                .prepare(&sql)
                .await
                .map_err(|_| "lookup_prepare_failed")?;
            Ok::<_, &'static str>((client, stmt))
        })
        .await
        .map_err(|_| "lookup_timeout")??;
        Ok(Reader {
            alias,
            client,
            stmt,
            fields: self.keys,
            timeout,
            spacing: Duration::from_secs(1) / self.queries_per_second,
            next: Instant::now(),
            metrics: Metrics::default(),
        })
    }
}

impl Reader {
    pub async fn fetch(&mut self, alias: &str, key: &Value) -> Result<Option<Value>> {
        if alias != self.alias
            || self.fields.iter().any(|k| {
                !matches!(
                    &key[k],
                    Value::Bool(_) | Value::Number(_) | Value::String(_)
                )
            })
        {
            return Err("invalid_lookup_key");
        }
        tokio::time::sleep_until(self.next.into()).await;
        let start = Instant::now();
        self.next = start + self.spacing;
        self.metrics.queries += 1;
        let answer =
            tokio::time::timeout(self.timeout, self.client.query(&self.stmt, &[key])).await;
        self.metrics.latency_us += start.elapsed().as_micros() as u64;
        let result = match answer {
            Err(_) => Err("lookup_timeout"),
            Ok(Err(e)) if e.code() == Some(&tokio_postgres::error::SqlState::QUERY_CANCELED) => {
                Err("lookup_timeout")
            }
            Ok(Err(_)) => Err("lookup_failed"),
            Ok(Ok(rows)) => match rows.as_slice() {
                [] => Ok(None),
                [row] => row
                    .try_get::<_, Value>(0)
                    .map(Some)
                    .map_err(|_| "invalid_lookup_row"),
                _ => Err("ambiguous_lookup"),
            },
        };
        match result {
            Ok(Some(_)) => self.metrics.hits += 1,
            Err(code) => {
                self.metrics.errors += 1;
                if code == "lookup_timeout" {
                    self.metrics.timeouts += 1;
                }
                eprintln!(
                    "{}",
                    json!({"event":"lookup_error","code":code,"metrics":self.metrics})
                );
            }
            _ => {}
        }
        result
    }
}
