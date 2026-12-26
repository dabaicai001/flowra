//! One election per schema-v3 database. The reserved scope contains an
//! ASCII control byte, so public runtime-record operations cannot address it.
//! The row is never deleted: revision is the epoch, sort_key the expiry in
//! database milliseconds. Wall clocks on the application hosts are irrelevant.

use super::{PgMetadataStore, RecordMutation, StoreError, db_error};
use tokio_postgres::Transaction;

const SCOPE: &str = "\x01flowra.coordinator.v1";

// Workers share the database for plugin handles and audit records but must
// never publish an assignment, sync transition or checkpoint decision.
pub(super) fn requires_leader(mutation: &RecordMutation) -> bool {
    let scope = match mutation {
        RecordMutation::Write(write) => &write.scope,
        RecordMutation::Delete(delete) => &delete.scope,
    };
    scope.starts_with("dispatch.") || scope.starts_with("checkpoint.") || scope == "management.sync"
}

const CLAIM: &str = "
    INSERT INTO flowra_runtime_records AS current (scope, key, revision, sort_key, value)
    SELECT $1, 'leader', 1, floor(extract(epoch FROM clock_timestamp())*1000)::bigint + $3,
           to_jsonb($2::text)
    WHERE NOT EXISTS (
        SELECT FROM flowra_runtime_records WHERE scope=$1 AND key='leader'
          AND sort_key > floor(extract(epoch FROM clock_timestamp())*1000)::bigint)
    ON CONFLICT (scope, key) DO UPDATE SET
        revision=current.revision+1, value=excluded.value, updated_at=clock_timestamp(),
        sort_key=floor(extract(epoch FROM clock_timestamp())*1000)::bigint + $3
    WHERE current.sort_key <= floor(extract(epoch FROM clock_timestamp())*1000)::bigint
    RETURNING revision";

#[derive(Debug)]
pub(super) struct CoordinatorLease {
    owner: String,
    epoch: i64,
    ttl_ms: i64,
}

fn fenced() -> StoreError {
    StoreError::Fenced("coordinator lease lost".into())
}

impl CoordinatorLease {
    pub(super) async fn guard(&self, tx: &Transaction<'_>) -> Result<(), StoreError> {
        tx.query_opt(
            "SELECT 1 FROM flowra_runtime_records WHERE scope=$1 AND key='leader'
             AND revision=$2 AND value=to_jsonb($3::text)
             AND sort_key > floor(extract(epoch FROM clock_timestamp())*1000)::bigint
             FOR SHARE",
            &[&SCOPE, &self.epoch, &self.owner],
        )
        .await
        .map_err(db_error)?
        .ok_or_else(fenced)?;
        Ok(())
    }
}

impl PgMetadataStore {
    /// Bind this connection to one epoch for its entire lifetime. A former
    /// leader must reopen the store and rebuild its scheduler, even if it
    /// retains the same node identity.
    pub async fn try_lead(&mut self, owner: &str, ttl_ms: u64) -> Result<Option<i64>, StoreError> {
        if self.coordinator.is_some() {
            return Err(fenced());
        }
        if !(6000..=15000).contains(&ttl_ms)
            || owner.is_empty()
            || owner.len() > 64
            || owner.bytes().any(|b| b.is_ascii_control())
        {
            return Err(StoreError::InvalidInput("invalid coordinator lease".into()));
        }
        let ttl_ms = ttl_ms as i64;
        let client = self.client.get_mut();
        // A suspended or partitioned client must not pin the election row
        // indefinitely in a transaction. Bound statements as well as idle gaps.
        client
            .batch_execute(
                "SET idle_in_transaction_session_timeout='3s';
                              SET statement_timeout='3s'",
            )
            .await
            .map_err(db_error)?;
        let Some(row) = client
            .query_opt(CLAIM, &[&SCOPE, &owner, &ttl_ms])
            .await
            .map_err(db_error)?
        else {
            return Ok(None);
        };
        let epoch = row.get(0);
        self.coordinator = Some(CoordinatorLease {
            owner: owner.into(),
            epoch,
            ttl_ms,
        });
        Ok(Some(epoch))
    }

    pub async fn renew_leadership(&self) -> Result<(), StoreError> {
        let lease = self.coordinator.as_ref().ok_or_else(fenced)?;
        self.extend_leadership(lease.ttl_ms).await
    }

    /// Expire the row in place. A late release cannot affect a successor.
    pub async fn release_leadership(&self) -> Result<(), StoreError> {
        self.extend_leadership(0).await
    }

    async fn extend_leadership(&self, ttl_ms: i64) -> Result<(), StoreError> {
        let lease = self.coordinator.as_ref().ok_or_else(fenced)?;
        let updated = self
            .client
            .lock()
            .await
            .execute(
                "UPDATE flowra_runtime_records SET updated_at=clock_timestamp(),
                sort_key=floor(extract(epoch FROM clock_timestamp())*1000)::bigint + $4
             WHERE scope=$1 AND key='leader' AND revision=$2 AND value=to_jsonb($3::text)
             AND sort_key > floor(extract(epoch FROM clock_timestamp())*1000)::bigint",
                &[&SCOPE, &lease.epoch, &lease.owner, &ttl_ms],
            )
            .await
            .map_err(db_error)?;
        if updated != 1 {
            return Err(fenced());
        }
        Ok(())
    }
}
