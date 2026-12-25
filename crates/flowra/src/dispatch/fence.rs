//! Validate persisted authority just before a native call. A reservation
//! alone is never proof of ownership after a reconnect or reassignment.
use super::{Allocation, PluginError, PluginRun, UnitResources, store};
use crate::storage::SharedBackend;
use serde::{Deserialize, Serialize};
use tokio::{sync::watch, time::Instant};

/// Non-secret target fence context derived from the persisted managed sync
/// record. Only the Worker native host injects it into the target process.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct SyncFence {
    pub sync_id: String,
    pub generation: u64,
    pub attempt: u64,
}

#[derive(Clone)]
pub(crate) struct PluginFence {
    pub worker: String,
    pub session: String,
    pub allocation: Allocation,
    pub job_id: String,
    pub sync_id: Option<String>,
    pub run: PluginRun,
    pub timeout_ms: u64,
    pub deadline: watch::Receiver<Instant>,
}

impl PluginFence {
    pub(crate) async fn verify(
        &self,
        shared: Option<&SharedBackend>,
        amount: UnitResources,
        form: &crate::plugin::PluginForm,
    ) -> Result<Option<SyncFence>, PluginError> {
        let Some(shared) = shared else {
            return if self.sync_id.is_some() {
                Err(PluginError::new("shared_storage_required"))
            } else {
                Ok(None)
            };
        };
        let fence = if let Some(id) = &self.sync_id {
            crate::management::verify_sync_order(
                shared,
                id,
                &self.job_id,
                &self.worker,
                &self.run,
                form,
            )
            .await?
        } else {
            None
        };
        // Read the assignment last, after any potentially slower manifest read.
        let record = shared
            .read_record(store::JOB_SCOPE, &self.job_id)
            .await
            .map_err(|_| PluginError::new("assignment_unavailable"))?
            .ok_or_else(|| PluginError::new("stale_assignment"))?;
        let job = store::decode_value(&self.job_id, record.value)
            .map_err(|_| PluginError::new("invalid_assignment"))?;
        if !job.authorizes(self, amount) {
            return Err(PluginError::new("stale_assignment"));
        }
        Ok(fence)
    }
}

pub(crate) async fn lease_expired(mut deadline: watch::Receiver<Instant>) {
    loop {
        let expires = *deadline.borrow_and_update();
        if Instant::now() >= expires {
            return;
        }
        tokio::select! {
            biased;
            _ = tokio::time::sleep_until(expires) => return,
            change = deadline.changed() => if change.is_err() { return; },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn lease_watch_stops_on_expiry_or_session_drop() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        rt.block_on(async {
            for close in [false, true] {
                let (tx, rx) = watch::channel(Instant::now() + Duration::from_secs(60));
                let mut watch = Box::pin(lease_expired(rx));
                assert!(
                    tokio::time::timeout(Duration::ZERO, &mut watch)
                        .await
                        .is_err()
                );
                tx.send_replace(Instant::now() + Duration::from_secs(60));
                assert!(
                    tokio::time::timeout(Duration::ZERO, &mut watch)
                        .await
                        .is_err()
                );
                if close {
                    drop(tx);
                } else {
                    tx.send_replace(Instant::now());
                }
                tokio::time::timeout(Duration::from_secs(1), watch)
                    .await
                    .unwrap();
            }
        });
    }
}
