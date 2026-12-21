use super::{Action, Allocation, MAX_UNITS, Order, Outcome, Receipt, Resources};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use std::time::Duration;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::Instant;

const MAX_RELEASED: usize = 4096;

struct Slot {
    capability: String,
    ticks: Arc<AtomicU64>,
    task: Option<JoinHandle<()>>,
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
    resources: Resources,
    slots: BTreeMap<Allocation, Slot>,
    released: BTreeSet<Allocation>,
    deadline: watch::Sender<Instant>,
    starts: u64,
}

impl Executor {
    pub fn new(resources: Resources) -> Self {
        Self {
            resources,
            slots: BTreeMap::new(),
            released: BTreeSet::new(),
            deadline: watch::channel(Instant::now()).0,
            starts: 0,
        }
    }

    pub fn renew(&self, expires: Instant) {
        self.deadline.send_replace(expires);
    }

    pub fn apply(&mut self, orders: Vec<Order>) -> Result<Vec<Receipt>, &'static str> {
        // Rotate the session rather than forget a terminal allocation.
        if self.released.len() >= MAX_RELEASED {
            return Err("session_history_full");
        }
        if orders.len() > MAX_UNITS as usize
            || orders.iter().any(|o| {
                o.allocation.unit >= MAX_UNITS
                    || o.allocation.generation == 0
                    || !crate::config::valid_id(&o.allocation.run_id)
            })
        {
            return Err("invalid_batch");
        }
        Ok(orders
            .into_iter()
            .map(|Order { allocation, action }| {
                let outcome = match action {
                    Action::Reserve { capability } => self.reserve(&allocation, capability),
                    Action::Start => self.start(&allocation),
                    Action::Cancel => {
                        self.slots.remove(&allocation);
                        self.released.insert(allocation.clone());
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

    fn reserve(&mut self, id: &Allocation, capability: String) -> Outcome {
        if let Some(slot) = self.slots.get(id) {
            return if slot.capability == capability {
                Outcome::Reserved
            } else {
                Outcome::Rejected
            };
        }
        if self.released.contains(id)
            || self.slots.len() >= self.resources.slots as usize
            || !self.resources.capabilities.contains(&capability)
            || self
                .slots
                .keys()
                .any(|a| a.run_id == id.run_id && a.unit == id.unit)
        {
            return Outcome::Rejected;
        }
        self.slots.insert(
            id.clone(),
            Slot {
                capability,
                ticks: Arc::default(),
                task: None,
            },
        );
        Outcome::Reserved
    }

    fn start(&mut self, id: &Allocation) -> Outcome {
        let Some(slot) = self.slots.get_mut(id) else {
            return Outcome::Failed;
        };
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

    pub fn health(&self) -> Value {
        let tasks:Vec<_> = self.slots.iter().map(|(id,slot)| {
            json!({
                "allocation":id, "running":slot.task.is_some(), "ticks":slot.ticks.load(Ordering::Relaxed)
            })
        }).collect();
        json!({"starts":self.starts,"tasks":tasks,"free":self.resources.slots as usize - tasks.len()})
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn duplicate_commands_and_stale_cancel_do_not_change_slot_ownership() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let _guard = rt.enter();
        let mut worker = Executor::new(Resources {
            slots: 1,
            capabilities: vec!["probe".into()],
        });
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
        assert_eq!(worker.health()["free"], 0);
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
                    },
                ),
                command(0, 1, Action::Start),
            ])
            .unwrap();
        assert_eq!(replay[0].outcome, Outcome::Rejected);
        assert_eq!(replay[1].outcome, Outcome::Failed);
        assert_eq!(worker.starts, 2);
    }
}
