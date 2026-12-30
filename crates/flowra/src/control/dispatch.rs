use super::{Result, Shared};
use crate::console::{Command, Submit};
use crate::dispatch::{Node, Nodes, Order, Receipt, Scheduler};
use crate::plugin::{PluginError, PluginStore};
use serde_json::Value;
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;
use tokio::time::Instant;

pub(crate) type TerminalHook = Arc<dyn Fn(&[String]) + Send + Sync>;

#[derive(Clone)]
pub(crate) struct Dispatch {
    state: Shared,
    scheduler: Arc<Mutex<Option<Scheduler>>>,
    plugins: Option<Arc<Mutex<PluginStore>>>,
    terminal_wake: Arc<Mutex<Option<TerminalHook>>>,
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
            terminal_wake: Arc::new(Mutex::new(None)),
        }
    }

    /// Install the management callback invoked after a terminal scheduling
    /// transaction is committed. The hook receives only `sync_id` hints and
    /// must not block on the caller or trust the hint as authoritative state.
    pub(crate) fn install_terminal_wake(&self, hook: TerminalHook) {
        if let Ok(mut slot) = self.terminal_wake.lock() {
            *slot = Some(hook);
        }
    }

    fn notify_terminals(&self, ids: &[String]) {
        let hook = self.terminal_wake.lock().ok().and_then(|slot| slot.clone());
        if let Some(hook) = hook {
            hook(ids);
        }
    }

    /// Wake every live Worker connection so it can pull any new orders from
    /// the scheduler. Waking is coalesced per connection by `Notify`.
    fn wake_workers(&self) {
        let wakes: Vec<Arc<Notify>> = {
            let Ok(state) = self.state.lock() else {
                return;
            };
            let now = Instant::now();
            state
                .online
                .values()
                .filter(|online| online.expires > now)
                .map(|online| online.wake.clone())
                .collect()
        };
        for wake in wakes {
            wake.notify_one();
        }
    }

    // Snapshot sessions after acquiring the scheduler lock. Never hold the
    // lease registry across SQLite operations or block Tokio's I/O threads.
    fn run<T>(&self, operation: impl FnOnce(&mut Scheduler, &Nodes) -> Result<T>) -> Result<T> {
        let mut guard = self.scheduler.lock().map_err(|_| "scheduler failed")?;
        let scheduler = guard.as_mut().ok_or("job store unavailable")?;
        if scheduler.needs_recovery() {
            scheduler.recover()?;
            if let Ok(mut state) = self.state.lock()
                && state.last_error == Some("scheduler_failed")
            {
                state.last_error = None;
                eprintln!("{}", serde_json::json!({"event":"scheduler_recovered"}));
            }
        }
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
                            draining: state.draining.contains(id),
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
        if let Err(reason) = &result {
            // Keep the scheduler handle, but quarantine its in-memory state.
            // The next command rebuilds from the committed store state before
            // doing any work, so a transient store failure cannot permanently
            // disable dispatch and leave checks or pauses waiting forever.
            if let Some(scheduler) = guard.as_mut() {
                scheduler.invalidate();
            }
            if let Ok(mut state) = self.state.lock() {
                state.last_error = Some("scheduler_failed");
            }
            eprintln!(
                "{}",
                serde_json::json!({"event":"scheduler_error","reason":reason})
            );
        }
        // Terminal notifications are emitted only for transitions whose
        // store commit succeeded. Drain them before releasing the lock.
        let notices = guard
            .as_mut()
            .map(Scheduler::take_terminals)
            .unwrap_or_default();
        let changed = guard.as_mut().is_some_and(Scheduler::take_changed);
        drop(guard);
        if changed {
            self.wake_workers();
        }
        if !notices.is_empty() {
            let ids: Vec<String> = notices
                .into_iter()
                .filter_map(|notice| notice.sync_id)
                .collect();
            if !ids.is_empty() {
                self.notify_terminals(&ids);
            }
        }
        result
    }

    pub fn command(&self, cmd: &Command) -> Result<Value> {
        let result = self.run(|scheduler, nodes| scheduler.handle(cmd, nodes));
        if result.is_ok() {
            // Submit/Cancel change the order set even when no job state
            // transition occurred during the same call.
            self.wake_workers();
        }
        result
    }

    /// Recompute placements after an out-of-band scheduling constraint change
    /// (for example a node entering or leaving maintenance drain). Existing
    /// running bindings stay live; only pending jobs are re-planned. Workers
    /// are woken even when no job state changed, so the next poll pulls any
    /// order created by the new constraint.
    pub fn refresh(&self) -> Result<()> {
        let result = self.run(|scheduler, nodes| scheduler.tick(nodes, None));
        self.wake_workers();
        result.map(|_| ())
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

    pub fn node_jobs(
        &self,
        worker: &str,
        scope: &str,
        cursor: usize,
        limit: usize,
    ) -> Result<Value> {
        self.run(|scheduler, nodes| {
            scheduler.tick(nodes, None)?;
            scheduler.node_jobs(worker, scope, cursor, limit, now_ms())
        })
    }

    pub fn node_jobs_page(
        &self,
        worker: &str,
        scope: &str,
        page: usize,
        limit: usize,
    ) -> Result<Value> {
        self.run(|scheduler, nodes| {
            scheduler.tick(nodes, None)?;
            scheduler.node_jobs_page(worker, scope, page, limit, now_ms())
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

    /// Recompute orders for one live session without new receipts. Used by
    /// pushed dispatch (event-driven wake) and after a Worker registers.
    pub async fn pump(&self, id: String, session: String) -> Result<Vec<Order>> {
        let dispatch = self.clone();
        tokio::task::spawn_blocking(move || {
            dispatch
                .run(|scheduler, nodes| {
                    if nodes.get(&id).is_none_or(|n| n.session != session) {
                        return Ok(None);
                    }
                    scheduler.poll(nodes, &id, &session, &[]).map(Some)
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
            // Keep the maintenance loop alive: the next round retries from
            // the committed state instead of abandoning the queue.
            if !matches!(
                tokio::task::spawn_blocking(move || dispatch.run(|s, n| s.tick(n, None))).await,
                Ok(Ok(_))
            ) && let Ok(mut state) = self.state.lock()
            {
                if state.last_error != Some("scheduler_failed") {
                    eprintln!(
                        "{}",
                        serde_json::json!({"event":"scheduler_maintenance_failed"})
                    );
                }
                state.last_error = Some("scheduler_failed");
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dispatch::{AlgorithmRef, Placement, Priority, UnitResources};
    use crate::storage::SharedBackend;
    use crate::storage::test_support::{MemoryObjects, MemoryRecords};
    use async_trait::async_trait;
    use flowra_store::{Record, RecordMutation, RecordOrder, RuntimeRecordsStore, StoreError};
    use std::sync::atomic::{AtomicBool, Ordering};

    struct FlakyRecords {
        inner: MemoryRecords,
        fail_next_mutation: AtomicBool,
    }

    #[async_trait]
    impl RuntimeRecordsStore for FlakyRecords {
        async fn get_record(
            &self,
            scope: &str,
            key: &str,
        ) -> std::result::Result<Option<Record>, StoreError> {
            self.inner.get_record(scope, key).await
        }

        async fn list_records(
            &self,
            scope: &str,
            prefix: &str,
            order: RecordOrder,
            limit: u32,
            offset: u64,
        ) -> std::result::Result<Vec<Record>, StoreError> {
            self.inner
                .list_records(scope, prefix, order, limit, offset)
                .await
        }

        async fn mutate_records(
            &self,
            mutations: &[RecordMutation],
        ) -> std::result::Result<Vec<Option<Record>>, StoreError> {
            if self.fail_next_mutation.swap(false, Ordering::SeqCst) {
                return Err(StoreError::Unavailable(
                    "injected transient scheduling store failure".into(),
                ));
            }
            self.inner.mutate_records(mutations).await
        }
    }

    fn submit(id: &str) -> Submit {
        Submit {
            id: id.into(),
            units: 1,
            capability: "probe".into(),
            pool: "default".into(),
            placement: Placement::default(),
            per_unit: UnitResources::default(),
            priority: Priority::Normal,
            algorithm: AlgorithmRef::default(),
            timeout_ms: crate::dispatch::DEFAULT_PLUGIN_TIMEOUT_MS,
            plugin: None,
            sync_id: None,
        }
    }

    #[test]
    fn transient_store_failure_reloads_committed_jobs_instead_of_disabling_dispatch() {
        let records = Arc::new(FlakyRecords {
            inner: MemoryRecords::default(),
            fail_next_mutation: AtomicBool::new(false),
        });
        let backend = Arc::new(
            SharedBackend::new(records.clone(), Arc::new(MemoryObjects::default())).unwrap(),
        );
        let scheduler = Scheduler::open_shared(backend, 8).unwrap();
        let state: Shared = Arc::new(Mutex::new(super::super::State::default()));
        let dispatch = Dispatch::new(state, scheduler, None);

        let first = dispatch.command(&Command::Submit(submit("first"))).unwrap();
        assert_eq!(first["event"], "job");

        records.fail_next_mutation.store(true, Ordering::SeqCst);
        assert!(
            dispatch
                .command(&Command::Submit(submit("second")))
                .is_err()
        );

        // The failed submission is not visible, while the committed job is
        // rebuilt from storage and dispatch continues serving commands.
        let missing = dispatch.command(&Command::Status("second".into())).unwrap();
        assert_eq!(missing["event"], "rejected");
        let first = dispatch.command(&Command::Status("first".into())).unwrap();
        assert_eq!(first["job_id"], "first");
        let second = dispatch
            .command(&Command::Submit(submit("second")))
            .unwrap();
        assert_eq!(second["event"], "job");
    }
}
