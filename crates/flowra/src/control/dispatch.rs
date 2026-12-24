use super::{Result, Shared};
use crate::console::{Command, Submit};
use crate::dispatch::{Node, Nodes, Order, Receipt, Scheduler};
use crate::plugin::{PluginError, PluginStore};
use serde_json::Value;
use std::sync::{Arc, Mutex};
use tokio::time::Instant;

#[derive(Clone)]
pub(crate) struct Dispatch {
    state: Shared,
    scheduler: Arc<Mutex<Option<Scheduler>>>,
    plugins: Option<Arc<Mutex<PluginStore>>>,
}

impl Dispatch {
    pub(super) fn new(
        state: Shared,
        scheduler: Scheduler,
        plugins: Option<Arc<Mutex<PluginStore>>>,
    ) -> Self {
        Self {
            state,
            scheduler: Arc::new(Mutex::new(Some(scheduler))),
            plugins,
        }
    }

    // Snapshot sessions after acquiring the scheduler lock. Never hold the
    // lease registry across SQLite operations or block Tokio's I/O threads.
    fn run<T>(&self, operation: impl FnOnce(&mut Scheduler, &Nodes) -> Result<T>) -> Result<T> {
        let mut guard = self.scheduler.lock().map_err(|_| "scheduler failed")?;
        let scheduler = guard.as_mut().ok_or("job store unavailable")?;
        let nodes = {
            let state = self.state.lock().unwrap();
            let now = Instant::now();
            state
                .online
                .iter()
                .filter(|(_, s)| s.expires > now)
                .filter_map(|(id, s)| {
                    Some((
                        id.clone(),
                        Node {
                            session: s.session.clone(),
                            resources: s.resources.clone()?,
                        },
                    ))
                })
                .collect()
        };
        let mut result = operation(scheduler, &nodes);
        if result.is_ok()
            && let Some(plugins) = &self.plugins
        {
            let check =
                |artifact: &crate::plugin::PluginArtifact| -> std::result::Result<(), PluginError> {
                    let store = plugins
                        .lock()
                        .map_err(|_| PluginError::new("plugin_store_unavailable"))?;
                    store.pinned_artifact_error(artifact)
                };
            if let Err(error) = scheduler.fail_missing_pinned(check) {
                result = Err(error);
            }
        }
        if result.is_err() {
            // No commands may leave the coordinator after a failed commit.
            *guard = None;
        }
        result
    }

    pub fn command(&self, cmd: &Command) -> Result<Value> {
        self.run(|scheduler, nodes| scheduler.handle(cmd, nodes))
    }

    pub fn list_jobs(&self, limit: usize, offset: usize) -> Result<Vec<Value>> {
        self.run(|scheduler, nodes| {
            scheduler.tick(nodes, None)?;
            scheduler.list(limit, offset, now_ms())
        })
    }

    pub fn find_run(&self, run_id: &str) -> Result<Option<Value>> {
        self.run(|scheduler, nodes| {
            scheduler.tick(nodes, None)?;
            scheduler.find_run(run_id, now_ms())
        })
    }

    pub fn validate_submit(&self, request: &Submit) -> Result<Value> {
        // A rejected read (invalid spec or job conflict) is not a failed
        // commit. Never disable dispatch or advance the ledger for a trial.
        self.run(|scheduler, nodes| Ok(scheduler.validate_submit(request, nodes, now_ms())))?
    }

    pub fn queue(&self, offset: usize) -> Result<Value> {
        self.run(|scheduler, _| Ok(scheduler.queue(offset, now_ms())))
    }

    pub async fn poll(
        &self,
        id: String,
        session: String,
        results: Vec<Receipt>,
    ) -> Result<Vec<Order>> {
        let dispatch = self.clone();
        tokio::task::spawn_blocking(move || {
            dispatch
                .run(|scheduler, nodes| {
                    if nodes.get(&id).is_none_or(|n| n.session != session) {
                        return Ok(None);
                    }
                    scheduler.poll(nodes, &id, &session, &results).map(Some)
                })?
                .ok_or("expired")
        })
        .await
        .map_err(|_| "scheduler failed")?
    }

    pub async fn maintain(self) {
        loop {
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            let dispatch = self.clone();
            if !matches!(
                tokio::task::spawn_blocking(move || dispatch.run(|s, n| s.tick(n, None))).await,
                Ok(Ok(()))
            ) {
                self.state.lock().unwrap().last_error = Some("scheduler_failed");
                break;
            }
        }
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}
