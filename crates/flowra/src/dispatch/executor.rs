use super::{
    Action, Allocation, MAX_UNITS, Order, Outcome, PLUGIN, Receipt, Resources, UnitResources,
};
use crate::control::exchange::{Channel, Network};
use crate::plugin::runtime_registry::RuntimeRegistry;
use crate::plugin::{Execution, PluginError, PluginStore};
use flowra_native_runtime::NativeLimits;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
};
use std::time::Duration;
use tokio::sync::{Notify, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;

const MAX_RELEASED: usize = 4096;

struct Slot {
    capability: String,
    amount: UnitResources,
    ticks: Arc<AtomicU64>,
    task: Option<JoinHandle<()>>,
    completion_notified: bool,
    channel: Option<Channel>,
    source: Option<tokio::sync::oneshot::Receiver<Result<Value, PluginError>>>,
}

impl Drop for Slot {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

// Each authenticated connection owns its reservations and live probes.
pub struct Executor {
    network: Option<Arc<Network>>,
    resources: Resources,
    slots: BTreeMap<Allocation, Slot>,
    released: BTreeMap<(String, u8), u64>,
    deadline: watch::Sender<Instant>,
    starts: u64,
    plugins: Option<Arc<Mutex<PluginStore>>>,
    runtime: Option<Arc<RuntimeRegistry>>,
    plugin_runs: u64,
    completion: Arc<Notify>,
}

impl Executor {
    pub fn resources(&self) -> &Resources {
        &self.resources
    }

    pub fn new(
        resources: Resources,
        network: Option<Arc<Network>>,
        plugins: Option<Arc<Mutex<PluginStore>>>,
    ) -> Self {
        let runtime = plugins
            .as_ref()
            .and_then(|plugins| plugins.lock().ok().map(|store| store.runtime_registry()));
        Self {
            network,
            resources,
            slots: BTreeMap::new(),
            released: BTreeMap::new(),
            deadline: watch::channel(Instant::now()).0,
            starts: 0,
            plugins,
            runtime,
            plugin_runs: 0,
            completion: Arc::new(Notify::new()),
        }
    }

    /// Notification channel for completed asynchronous plugin runs. The
    /// session loop selects on this instead of polling plugin slots.
    pub(crate) fn completion_notify(&self) -> Arc<Notify> {
        self.completion.clone()
    }

    /// Return allocations whose asynchronous plugin task has finished but
    /// whose terminal receipt has not yet been reported to the Coordinator.
    pub(crate) fn take_completed(&mut self) -> Vec<Allocation> {
        let mut completed = Vec::new();
        for (allocation, slot) in &mut self.slots {
            if slot.source.is_some()
                && !slot.completion_notified
                && slot.task.as_ref().is_some_and(JoinHandle::is_finished)
            {
                slot.completion_notified = true;
                completed.push(allocation.clone());
            }
        }
        completed
    }

    pub fn renew(&self, expires: Instant) {
        self.deadline.send_replace(expires);
    }

    /// Wake the control loop once per completed plugin allocation. Joining
    /// never consumes the result or frees the slot. InspectPlugin/Cancel
    /// still own those transitions, in the Coordinator's order.
    #[allow(dead_code)]
    pub(crate) async fn plugin_finished(&mut self) {
        std::future::poll_fn(|cx| {
            for slot in self.slots.values_mut() {
                if slot.source.is_some()
                    && !slot.completion_notified
                    && let Some(task) = slot.task.as_mut()
                    && std::pin::Pin::new(task).poll(cx).is_ready()
                {
                    slot.completion_notified = true;
                    return std::task::Poll::Ready(());
                }
            }
            std::task::Poll::Pending
        })
        .await
    }

    fn release(&mut self, id: &Allocation) {
        self.slots.remove(id);
        let generation = self
            .released
            .entry((id.run_id.clone(), id.unit))
            .or_default();
        *generation = (*generation).max(id.generation);
    }

    #[cfg(test)]
    fn apply(&mut self, orders: Vec<Order>) -> Result<Vec<Receipt>, &'static str> {
        self.apply_for("worker", "session", orders)
    }

    pub fn apply_for(
        &mut self,
        worker: &str,
        session: &str,
        orders: Vec<Order>,
    ) -> Result<Vec<Receipt>, &'static str> {
        // Rotate the session rather than forget a terminal allocation.
        if self.released.len() >= MAX_RELEASED {
            return Err("session_history_full");
        }
        if orders.len() > MAX_UNITS as usize
            || orders.iter().any(|order| {
                order.allocation.unit >= MAX_UNITS
                    || order.allocation.generation == 0
                    || !crate::config::valid_id(&order.allocation.run_id)
                    || matches!(
                        &order.action,
                        Action::Reserve {
                            capability,
                            resources,
                        } if !crate::config::valid_id(capability) || !resources.valid()
                    )
                    || matches!(
                        &order.action,
                        Action::StartPlugin { job_id, sync_id, timeout_ms, .. }
                            if !crate::config::valid_id(job_id)
                            || sync_id.as_deref().is_some_and(|id| !crate::config::valid_id(id))
                            || !super::valid_plugin_timeout(*timeout_ms)
                    )
            })
        {
            return Err("invalid_batch");
        }
        Ok(orders
            .into_iter()
            .map(|Order { allocation, action }| {
                let outcome = match action {
                    Action::Reserve {
                        capability,
                        resources,
                    } => self.reserve(&allocation, capability, resources),
                    Action::Start => self.start(&allocation),
                    Action::StartPlugin {
                        job_id,
                        sync_id,
                        run,
                        timeout_ms,
                    } => self.run_plugin(super::PluginFence {
                        worker: worker.into(),
                        session: session.into(),
                        allocation: allocation.clone(),
                        job_id,
                        sync_id,
                        run,
                        timeout_ms,
                        deadline: self.deadline.subscribe(),
                    }),
                    Action::Listen { peer } => self.exchange(&allocation, peer, None),
                    Action::Send { peer, port } => self.exchange(&allocation, peer, Some(port)),
                    Action::Inspect => self
                        .slots
                        .get(&allocation)
                        .and_then(|s| s.channel.as_ref())
                        .map_or(Outcome::Failed, Channel::inspect),
                    Action::InspectPlugin => self.inspect_plugin(&allocation),
                    Action::Cancel => {
                        self.release(&allocation);
                        Outcome::Released
                    }
                };
                Receipt {
                    allocation,
                    outcome,
                }
            })
            .collect())
    }

    fn reserved(&self) -> UnitResources {
        self.slots
            .values()
            .try_fold(UnitResources::ZERO, |total, slot| {
                total.checked_add(&slot.amount)
            })
            .unwrap_or(UnitResources {
                slots: u16::MAX,
                cpu_millis: u32::MAX,
                memory_mib: u64::MAX,
            })
    }

    fn reserve(&mut self, id: &Allocation, capability: String, amount: UnitResources) -> Outcome {
        if let Some(slot) = self.slots.get(id) {
            return if slot.capability == capability && slot.amount == amount {
                Outcome::Reserved
            } else {
                Outcome::Rejected
            };
        }
        if self
            .released
            .get(&(id.run_id.clone(), id.unit))
            .is_some_and(|generation| *generation >= id.generation)
            || self.slots.len() >= self.resources.slots as usize
            || !self.resources.capabilities.contains(&capability)
            || self
                .slots
                .keys()
                .any(|a| a.run_id == id.run_id && a.unit == id.unit)
        {
            return Outcome::Rejected;
        }
        let available = self
            .resources
            .capacity()
            .checked_sub(&self.reserved())
            .unwrap_or(UnitResources::ZERO);
        if !amount.fits(&available) {
            return Outcome::Rejected;
        }
        self.slots.insert(
            id.clone(),
            Slot {
                capability,
                amount,
                ticks: Arc::default(),
                task: None,
                completion_notified: false,
                channel: None,
                source: None,
            },
        );
        Outcome::Reserved
    }

    fn exchange(&mut self, id: &Allocation, peer: String, destination: Option<u16>) -> Outcome {
        let (Some(network), Some(slot)) = (&self.network, self.slots.get_mut(id)) else {
            return Outcome::Failed;
        };
        if slot.capability != super::EXCHANGE || Instant::now() >= *self.deadline.borrow() {
            return Outcome::Failed;
        }
        if let Some(channel) = &slot.channel {
            return channel.started(&peer, destination);
        }
        let Ok(channel) = Channel::start(
            network.clone(),
            id.clone(),
            peer.clone(),
            destination,
            self.deadline.subscribe(),
        ) else {
            return Outcome::Failed;
        };
        let outcome = channel.started(&peer, destination);
        slot.channel = Some(channel);
        self.starts += 1;
        outcome
    }

    fn start(&mut self, id: &Allocation) -> Outcome {
        let Some(slot) = self.slots.get_mut(id) else {
            return Outcome::Failed;
        };
        if slot.capability == super::EXCHANGE || slot.capability == PLUGIN {
            return Outcome::Failed;
        }
        if slot.task.is_none() {
            let ticks = slot.ticks.clone();
            let deadline = self.deadline.subscribe();
            slot.task = Some(tokio::spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    if Instant::now() >= *deadline.borrow() {
                        break;
                    }
                    ticks.fetch_add(1, Ordering::Relaxed);
                }
            }));
            self.starts += 1;
        }
        Outcome::Running
    }

    fn inspect_plugin(&mut self, id: &Allocation) -> Outcome {
        let Some(slot) = self.slots.get_mut(id) else {
            return Outcome::Failed;
        };
        let Some(rx) = &mut slot.source else {
            return Outcome::Failed;
        };
        use tokio::sync::oneshot::error::TryRecvError;
        let result = match rx.try_recv() {
            Err(TryRecvError::Empty) => return Outcome::Running,
            Err(TryRecvError::Closed) => Err(PluginError::new("source_process_failed")),
            Ok(result) => result,
        };
        self.finish_plugin(id, result)
    }

    /// WASM returns immediately. A process source holds its reservation until
    /// Inspect observes completion, or dropping the slot cancels the child.
    fn run_plugin(&mut self, fence: super::PluginFence) -> Outcome {
        let id = &fence.allocation;
        let run = &fence.run;
        let Some(slot) = self.slots.get(id) else {
            return Outcome::Failed;
        };
        if slot.capability != PLUGIN
            || !self.resources.plugins.contains(&run.plugin)
            || Instant::now() >= *self.deadline.borrow()
        {
            return Outcome::Failed;
        }
        if slot.source.is_some() {
            return Outcome::Running;
        }
        let Some(plugins) = &self.plugins else {
            return self.finish_plugin(id, Err(PluginError::new("plugins_unavailable")));
        };
        let amount = slot.amount;
        let limits = match NativeLimits::new(
            amount.cpu_millis,
            amount.memory_mib,
            Duration::from_millis(fence.timeout_ms),
        ) {
            Ok(limits) => limits,
            Err(error) => return self.finish_plugin(id, Err(error)),
        };
        self.starts += 1;
        self.plugin_runs += 1;
        let result = match plugins.lock() {
            Ok(store) => store.start_assigned(run, limits, Some((fence.clone(), amount))),
            Err(_) => Err(PluginError::new("runtime_unavailable")),
        };
        match result {
            Ok(Execution::Pending(task, rx)) => {
                let slot = self.slots.get_mut(id).expect("reserved slot");
                let notify = self.completion.clone();
                slot.task = Some(tokio::spawn(async move {
                    // Abort the real plugin task when this waiter is aborted
                    // (cancel, lease loss, session reset). Dropping a bare
                    // JoinHandle only detaches it, which would leave a native
                    // plugin process alive after its runtime reference was
                    // released. T12 requires the reverse: release and process
                    // termination must agree.
                    struct AbortOnDrop(tokio::task::JoinHandle<()>);
                    impl Drop for AbortOnDrop {
                        fn drop(&mut self) {
                            self.0.abort();
                        }
                    }
                    let mut guard = AbortOnDrop(task);
                    let _ = (&mut guard.0).await;
                    notify.notify_one();
                }));
                slot.source = Some(rx);
                Outcome::Running
            }
            Ok(Execution::Ready(result)) => self.finish_plugin(id, Ok(result)),
            Err(error) => self.finish_plugin(id, Err(error)),
        }
    }

    fn finish_plugin(&mut self, id: &Allocation, result: Result<Value, PluginError>) -> Outcome {
        // A terminal result cannot be acknowledged twice: replaying the start
        // order sees no slot and returns Failed.
        self.release(id);
        match result {
            Ok(result) => match serde_json::to_vec(&result) {
                Ok(bytes) if bytes.len() <= flowra_plugin_sdk::MAX_RESPONSE_BYTES => {
                    Outcome::Completed { result }
                }
                _ => Outcome::PluginFailed {
                    error: PluginError::new("response_too_large"),
                },
            },
            Err(error) => Outcome::PluginFailed { error },
        }
    }

    pub fn health(&self) -> Value {
        let capacity = self.resources.capacity();
        let reserved = self.reserved();
        let free = capacity
            .checked_sub(&reserved)
            .unwrap_or(UnitResources::ZERO);
        let tasks: Vec<_> = self
            .slots
            .iter()
            .map(|(id, slot)| {
                json!({
                    "allocation": id,
                    "running": slot.task.is_some() || slot.channel.as_ref().is_some_and(|c| c.inspect() == Outcome::Running),
                    "capability": slot.capability,
                    "exchange": slot.channel.as_ref().map(Channel::health),
                    "ticks": slot.ticks.load(Ordering::Relaxed),
                    "resources": slot.amount,
                })
            })
            .collect();
        let mut value = json!({
            "starts": self.starts,
            "pluginRuns": self.plugin_runs,
            "tasks": tasks,
            "capacity": capacity,
            "reserved": reserved,
            "free": free,
        });
        if let Some(runtime) = &self.runtime {
            value["runtime"] = runtime.snapshot();
        }
        value
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plugin::PluginRun;
    use std::collections::BTreeMap;

    fn resources(slots: u8, cpu_millis: u32, memory_mib: u64) -> Resources {
        Resources {
            slots,
            capabilities: vec!["probe".into()],
            exchange_peers: vec![],
            plugins: Default::default(),
            pool: "default".into(),
            labels: BTreeMap::new(),
            cpu_millis,
            memory_mib,
        }
    }

    #[test]
    fn plugin_notification_is_once_and_keeps_result_until_inspection() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut capacity = resources(1, 2000, 2048);
            capacity.capabilities = vec![PLUGIN.into()];
            let mut worker = Executor::new(capacity, None, None);
            let id = Allocation {
                run_id: "r".into(),
                unit: 0,
                generation: 1,
            };
            assert_eq!(
                worker.reserve(&id, PLUGIN.into(), UnitResources::default()),
                Outcome::Reserved
            );
            let (tx, rx) = tokio::sync::oneshot::channel();
            let slot = worker.slots.get_mut(&id).unwrap();
            slot.source = Some(rx);
            slot.task = Some(tokio::spawn(async move {
                tx.send(Ok(json!({"rows":1}))).unwrap();
            }));
            tokio::time::timeout(Duration::from_secs(1), worker.plugin_finished())
                .await
                .unwrap();
            assert_eq!(worker.health()["free"]["slots"], 0);
            assert!(
                tokio::time::timeout(Duration::from_millis(5), worker.plugin_finished())
                    .await
                    .is_err()
            );
            assert_eq!(
                worker.inspect_plugin(&id),
                Outcome::Completed {
                    result: json!({"rows":1})
                }
            );
            assert_eq!(worker.inspect_plugin(&id), Outcome::Failed);
            assert_eq!(worker.health()["free"]["slots"], 1);
        });
    }

    #[test]
    fn duplicate_commands_and_stale_cancel_do_not_change_slot_ownership() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let _guard = rt.enter();
        let mut worker = Executor::new(resources(1, 2000, 2048), None, None);
        let command = |unit, generation, action| Order {
            allocation: Allocation {
                run_id: "r".into(),
                unit,
                generation,
            },
            action,
        };
        let reserve = Action::Reserve {
            capability: "probe".into(),
            resources: UnitResources::default(),
        };
        let replies = worker
            .apply(vec![
                command(0, 1, reserve.clone()),
                command(1, 1, reserve.clone()),
            ])
            .unwrap();
        assert_eq!(replies[0].outcome, Outcome::Reserved);
        assert_eq!(replies[1].outcome, Outcome::Rejected);
        assert_eq!(worker.starts, 0);
        for _ in 0..2 {
            worker
                .apply(vec![
                    command(0, 1, reserve.clone()),
                    command(0, 1, Action::Start),
                ])
                .unwrap();
        }
        assert_eq!(worker.starts, 1);
        for _ in 0..2 {
            assert_eq!(
                worker.apply(vec![command(0, 1, Action::Cancel)]).unwrap()[0].outcome,
                Outcome::Released
            );
        }
        worker
            .apply(vec![
                command(0, 2, reserve),
                command(0, 2, Action::Start),
                command(0, 1, Action::Cancel),
            ])
            .unwrap();
        assert_eq!(worker.starts, 2);
        assert_eq!(worker.health()["free"]["slots"], 0);
        assert_eq!(
            worker.apply(vec![command(0, 1, Action::Start)]).unwrap()[0].outcome,
            Outcome::Failed
        );
        worker.apply(vec![command(0, 2, Action::Cancel)]).unwrap();
        let replay = worker
            .apply(vec![
                command(
                    0,
                    1,
                    Action::Reserve {
                        capability: "probe".into(),
                        resources: UnitResources::default(),
                    },
                ),
                command(0, 1, Action::Start),
            ])
            .unwrap();
        assert_eq!(replay[0].outcome, Outcome::Rejected);
        assert_eq!(replay[1].outcome, Outcome::Failed);
        assert_eq!(worker.starts, 2);
    }

    #[test]
    fn unseen_older_generation_cannot_reserve_after_newer_release() {
        let mut worker = Executor::new(resources(1, 2000, 2048), None, None);
        let order = |generation, action| Order {
            allocation: Allocation {
                run_id: "run".into(),
                unit: 0,
                generation,
            },
            action,
        };
        let reserve = Action::Reserve {
            capability: "probe".into(),
            resources: UnitResources::default(),
        };
        let replies = worker
            .apply(vec![
                order(3, reserve.clone()),
                order(3, Action::Cancel),
                order(2, reserve.clone()),
                order(4, reserve),
            ])
            .unwrap();
        assert_eq!(replies[0].outcome, Outcome::Reserved);
        assert_eq!(replies[1].outcome, Outcome::Released);
        assert_eq!(replies[2].outcome, Outcome::Rejected);
        assert_eq!(replies[3].outcome, Outcome::Reserved);
    }

    #[test]
    fn local_quota_rejects_overcommit_and_conflicting_replays() {
        let mut worker = Executor::new(resources(2, 3000, 2048), None, None);
        let heavy = UnitResources {
            slots: 1,
            cpu_millis: 2000,
            memory_mib: 1024,
        };
        let second = UnitResources {
            slots: 1,
            cpu_millis: 1500,
            memory_mib: 1024,
        };
        let order = |unit, resources| Order {
            allocation: Allocation {
                run_id: "r".into(),
                generation: 1,
                unit,
            },
            action: Action::Reserve {
                capability: "probe".into(),
                resources,
            },
        };
        let first = worker.apply(vec![order(0, heavy)]).unwrap();
        assert_eq!(first[0].outcome, Outcome::Reserved);
        // Slots and memory would still fit, but CPU would exceed the limit.
        let too_much = worker.apply(vec![order(1, second)]).unwrap();
        assert_eq!(too_much[0].outcome, Outcome::Rejected);
        assert_eq!(worker.health()["reserved"]["cpuMillis"], 2000);
        assert_eq!(worker.health()["free"]["cpuMillis"], 1000);
        // A different request for the same allocation is not a duplicate.
        let conflicting = worker
            .apply(vec![order(
                0,
                UnitResources {
                    memory_mib: 512,
                    ..heavy
                },
            )])
            .unwrap();
        assert_eq!(conflicting[0].outcome, Outcome::Rejected);
        let duplicate = worker
            .apply(vec![order(0, heavy), order(0, heavy)])
            .unwrap();
        assert!(duplicate.iter().all(|r| r.outcome == Outcome::Reserved));
        assert_eq!(worker.health()["reserved"], json!(heavy));
        assert_eq!(worker.health()["tasks"].as_array().unwrap().len(), 1);

        let release = worker
            .apply(vec![Order {
                allocation: Allocation {
                    run_id: "r".into(),
                    generation: 1,
                    unit: 0,
                },
                action: Action::Cancel,
            }])
            .unwrap();
        assert_eq!(release[0].outcome, Outcome::Released);
        assert_eq!(worker.health()["reserved"], json!(UnitResources::ZERO));
        assert_eq!(
            worker.health()["free"],
            json!(resources(2, 3000, 2048).capacity())
        );
        assert_eq!(
            worker.apply(vec![order(1, second)]).unwrap()[0].outcome,
            Outcome::Reserved
        );
    }

    #[test]
    fn plugin_start_rejects_unsupported_timeout_before_touching_slots() {
        let mut worker = Executor::new(resources(1, 2000, 2048), None, None);
        let run = PluginRun {
            plugin: crate::plugin::PluginArtifact {
                id: "org.flowra.example.normalize".into(),
                version: "0.1.0".into(),
                digest: "a".repeat(64),
            },
            operation: "transform".into(),
            config: Value::Null,
            input: Value::Null,
        };
        let order = |timeout_ms| Order {
            allocation: Allocation {
                run_id: "r".into(),
                generation: 1,
                unit: 0,
            },
            action: Action::StartPlugin {
                job_id: "job".into(),
                sync_id: None,
                run: run.clone(),
                timeout_ms,
            },
        };
        for timeout_ms in [0, 999, crate::dispatch::MAX_PLUGIN_TIMEOUT_MS + 1] {
            assert_eq!(
                worker.apply(vec![order(timeout_ms)]).unwrap_err(),
                "invalid_batch"
            );
        }
        assert_eq!(worker.health()["reserved"], json!(UnitResources::ZERO));
        // A valid timeout alone is not authority to start without a reservation.
        assert_eq!(
            worker
                .apply(vec![order(crate::dispatch::MIN_PLUGIN_TIMEOUT_MS)])
                .unwrap()[0]
                .outcome,
            Outcome::Failed
        );
    }
}
