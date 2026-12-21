use super::store::Store;
use super::{Action, Allocation, MAX_UNITS, Nodes, Order, Outcome, Receipt};
use crate::config::valid_id;
use crate::console::Command;
use crate::control::{LEASE, identifier};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::path::Path;
use tokio::time::{Duration, Instant};

const DECISION_TIMEOUT: Duration = Duration::from_secs(4);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum Phase {
    Pending,
    Reserving,
    Starting,
    Running,
    Recovering,
    Cancelling,
    Cancelled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum Stage {
    Requested,
    Reserved,
    Running,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Binding {
    unit: u8,
    worker: String,
    session: String,
    stage: Stage,
    #[serde(skip)]
    fence: Option<Instant>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Job {
    pub job_id: String,
    run_id: String,
    generation: u64,
    capability: String,
    units: u8,
    pub phase: Phase,
    assignments: Vec<Binding>,
    previous: Vec<Binding>,
    rejected: Vec<(u8, String)>,
    #[serde(skip)]
    deadline: Option<Instant>,
}

impl Job {
    pub fn valid(&self) -> bool {
        valid_id(&self.job_id)
            && valid_id(&self.run_id)
            && valid_id(&self.capability)
            && (1..=MAX_UNITS).contains(&self.units)
            && self.generation > 0
            && self.assignments.len() <= self.units as usize
            && self.assignments.iter().enumerate().all(|(i, b)| {
                b.unit < self.units
                    && valid_id(&b.worker)
                    && valid_id(&b.session)
                    && !self.assignments[..i].iter().any(|p| p.unit == b.unit)
            })
            && match self.phase {
                Phase::Pending | Phase::Cancelled => self.assignments.is_empty(),
                Phase::Running | Phase::Starting => self.assignments.len() == self.units as usize,
                _ => true,
            }
    }

    fn release(&mut self, phase: Phase) {
        self.previous = self.assignments.clone();
        self.deadline = None;
        self.phase = phase;
    }

    fn apply(&mut self, worker: &str, session: &str, receipt: &Receipt) {
        let key = &receipt.allocation;
        if key.run_id != self.run_id || key.generation != self.generation {
            return;
        }
        let Some(index) = self
            .assignments
            .iter()
            .position(|b| b.worker == worker && b.session == session && b.unit == key.unit)
        else {
            return;
        };
        if matches!(self.phase, Phase::Recovering | Phase::Cancelling) {
            if receipt.outcome == Outcome::Released {
                self.assignments.remove(index);
            }
            return;
        }
        match receipt.outcome {
            Outcome::Reserved => self.assignments[index].stage = Stage::Reserved,
            Outcome::Running => self.assignments[index].stage = Stage::Running,
            Outcome::Rejected => {
                self.assignments.remove(index);
                self.rejected.push((key.unit, worker.to_owned()));
            }
            Outcome::Failed => self.release(Phase::Recovering),
            Outcome::Released => {}
        }
    }

    fn advance(&mut self, nodes: &Nodes, now: Instant) -> Result<(), &'static str> {
        let live = |b: &Binding| {
            nodes
                .get(&b.worker)
                .is_some_and(|node| node.session == b.session)
        };
        if matches!(
            self.phase,
            Phase::Reserving | Phase::Starting | Phase::Running
        ) && (self.deadline.is_some_and(|t| t <= now) || !self.assignments.iter().all(live))
        {
            self.release(Phase::Recovering);
        }
        match self.phase {
            Phase::Recovering | Phase::Cancelling => {
                // A disconnected worker may still be using its last acknowledged lease.
                self.assignments
                    .retain_mut(|b| live(b) || *b.fence.get_or_insert(now + LEASE) > now);
                if self.assignments.is_empty() {
                    self.rejected.clear();
                    self.phase = if self.phase == Phase::Cancelling {
                        Phase::Cancelled
                    } else {
                        self.generation = self
                            .generation
                            .checked_add(1)
                            .ok_or("generation exhausted")?;
                        Phase::Pending
                    };
                }
            }
            Phase::Reserving
                if self.assignments.len() == self.units as usize
                    && self.assignments.iter().all(|b| b.stage == Stage::Reserved) =>
            {
                self.phase = Phase::Starting;
                self.deadline = Some(now + DECISION_TIMEOUT);
            }
            Phase::Starting if self.assignments.iter().all(|b| b.stage == Stage::Running) => {
                self.phase = Phase::Running;
                self.deadline = None;
            }
            _ => {}
        }
        Ok(())
    }

    fn plan(
        &mut self,
        nodes: &Nodes,
        free: &mut std::collections::BTreeMap<&str, u8>,
        now: Instant,
    ) {
        if !matches!(self.phase, Phase::Pending | Phase::Reserving) {
            return;
        }
        if self.assignments.len() == self.units as usize {
            return;
        }
        let mut additions: Vec<Binding> = Vec::new();
        for unit in 0..self.units {
            if self.assignments.iter().any(|b| b.unit == unit) {
                continue;
            }
            let Some((worker, node)) = nodes.iter().find(|(id, n)| {
                free[id.as_str()] > 0
                    && n.resources.capabilities.contains(&self.capability)
                    && !self.rejected.iter().any(|(u, w)| *u == unit && w == *id)
            }) else {
                // Do not reserve a partial group on initial placement.
                for b in additions {
                    *free.get_mut(b.worker.as_str()).unwrap() += 1;
                }
                return;
            };
            *free.get_mut(worker.as_str()).unwrap() -= 1;
            additions.push(Binding {
                unit,
                worker: worker.clone(),
                session: node.session.clone(),
                stage: Stage::Requested,
                fence: None,
            });
        }
        self.assignments.extend(additions);
        self.phase = Phase::Reserving;
        self.deadline.get_or_insert(now + DECISION_TIMEOUT);
    }

    fn orders(&self, worker: &str, session: &str, out: &mut Vec<Order>) {
        for b in &self.assignments {
            if b.worker != worker || b.session != session {
                continue;
            }
            let action = match (self.phase, b.stage) {
                (Phase::Reserving, Stage::Requested) => Action::Reserve {
                    capability: self.capability.clone(),
                },
                (Phase::Starting, Stage::Reserved) => Action::Start,
                (Phase::Recovering | Phase::Cancelling, _) => Action::Cancel,
                _ => continue,
            };
            out.push(Order {
                allocation: Allocation {
                    run_id: self.run_id.clone(),
                    generation: self.generation,
                    unit: b.unit,
                },
                action,
            });
        }
    }

    fn event(&self, nodes: &Nodes) -> Value {
        let mut event = json!({"event":"job","job_id":self.job_id,"run_id":self.run_id,"generation":self.generation,
            "state":self.phase,"capability":self.capability,"units":self.units,"assignments":self.assignments,
            "previous":self.previous,"rejected":self.rejected});
        if self.phase == Phase::Pending {
            event["reason"] = json!(if nodes.is_empty() {
                "no_available_worker"
            } else if !nodes
                .values()
                .any(|n| n.resources.capabilities.contains(&self.capability))
            {
                "capability_unavailable"
            } else {
                "insufficient_slots"
            });
        }
        event
    }
}

pub struct Scheduler {
    store: Store,
    active: Vec<Job>,
    limit: usize,
}

impl Scheduler {
    pub fn open(path: &Path, limit: usize) -> Result<Self, &'static str> {
        if limit > 1024 {
            return Err("dispatch supports at most 1024 active jobs");
        }
        let store = Store::open(path)?;
        let mut active = store.active(limit)?;
        for job in &mut active {
            if matches!(
                job.phase,
                Phase::Running | Phase::Starting | Phase::Reserving
            ) {
                job.release(Phase::Recovering);
                store.save(job)?;
            }
        }
        Ok(Self {
            store,
            active,
            limit,
        })
    }

    pub fn tick(
        &mut self,
        nodes: &Nodes,
        report: Option<(&str, &str, &[Receipt])>,
    ) -> Result<(), &'static str> {
        if self.active.is_empty() {
            return Ok(());
        }
        // Persist all acknowledgements and placements from this round before
        // returning any commands. On failure the dispatcher stops serving.
        let tx = self.store.transaction()?;
        let now = Instant::now();
        let mut free: std::collections::BTreeMap<_, _> = nodes
            .iter()
            .map(|(id, n)| (id.as_str(), n.resources.slots))
            .collect();
        for job in &mut self.active {
            let before = job.clone();
            if let Some((id, session, receipts)) = report {
                for r in receipts {
                    job.apply(id, session, r);
                }
            }
            job.advance(nodes, now)?;
            if *job != before {
                self.store.save(job)?;
            }
            for b in &job.assignments {
                if nodes
                    .get(&b.worker)
                    .is_some_and(|node| node.session == b.session)
                {
                    let count = free.get_mut(b.worker.as_str()).unwrap();
                    *count = count.checked_sub(1).ok_or("slot accounting error")?;
                }
            }
        }
        self.active.retain(|j| j.phase != Phase::Cancelled);
        for job in &mut self.active {
            let count = job.assignments.len();
            job.plan(nodes, &mut free, now);
            if job.assignments.len() != count {
                self.store.save(job)?;
            }
        }
        tx.commit().map_err(|_| "cannot commit scheduling decision")
    }

    pub fn poll(
        &mut self,
        nodes: &Nodes,
        id: &str,
        session: &str,
        receipts: &[Receipt],
    ) -> Result<Vec<Order>, &'static str> {
        self.tick(nodes, Some((id, session, receipts)))?;
        let mut orders = Vec::new();
        for job in &self.active {
            job.orders(id, session, &mut orders);
        }
        orders.sort_by_key(|o| !matches!(o.action, Action::Cancel));
        Ok(orders)
    }

    pub fn handle(&mut self, cmd: &Command, nodes: &Nodes) -> Result<Value, &'static str> {
        self.tick(nodes, None)?;
        let id = match cmd {
            Command::Health => {
                return Ok(json!({"event":"health","active":self.active.len(),
                "pending":self.active.iter().filter(|j| j.phase==Phase::Pending).count()}));
            }
            Command::Submit(id, units, capability) => {
                if let Some(job) = self.store.get(id)? {
                    if job.units != *units || job.capability != *capability {
                        return Ok(rejected(id, "job_conflict"));
                    }
                    return Ok(job.event(nodes));
                }
                if self.active.len() >= self.limit {
                    return Ok(rejected(id, "queue_full"));
                }
                let job = Job {
                    job_id: id.clone(),
                    run_id: identifier()?,
                    generation: 1,
                    capability: capability.clone(),
                    units: *units,
                    phase: Phase::Pending,
                    assignments: vec![],
                    previous: vec![],
                    rejected: vec![],
                    deadline: None,
                };
                self.store.save(&job)?;
                self.active.push(job);
                self.tick(nodes, None)?;
                id
            }
            Command::Status(id) => id,
            Command::Cancel(id) => {
                if let Some(job) = self
                    .active
                    .iter_mut()
                    .find(|job| job.job_id == *id && job.phase != Phase::Cancelling)
                {
                    job.release(Phase::Cancelling);
                    job.advance(nodes, Instant::now())?;
                    self.store.save(job)?;
                    self.active.retain(|j| j.phase != Phase::Cancelled);
                }
                id
            }
            _ => return Err("invalid scheduler command"),
        };
        Ok(self
            .store
            .get(id)?
            .map_or_else(|| rejected(id, "job_not_found"), |j| j.event(nodes)))
    }
}

fn rejected(id: &str, reason: &str) -> Value {
    json!({"event":"rejected","job_id":id,"reason":reason})
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dispatch::{Node, Resources};

    #[test]
    fn reservation_timeout_cancels_successes_before_new_attempt() {
        let tmp = tempfile::tempdir().unwrap();
        let mut scheduler = Scheduler::open(&tmp.path().join("jobs.db"), 1).unwrap();
        let nodes = Nodes::from([(
            "a".into(),
            Node {
                session: "s".into(),
                resources: Resources {
                    slots: 2,
                    capabilities: vec!["probe".into()],
                },
            },
        )]);
        scheduler
            .handle(&Command::Submit("job".into(), 2, "probe".into()), &nodes)
            .unwrap();
        let orders = scheduler.poll(&nodes, "a", "s", &[]).unwrap();
        let first = orders[0].allocation.clone();
        let receipts = [
            Receipt {
                allocation: first.clone(),
                outcome: Outcome::Reserved,
            },
            Receipt {
                allocation: orders[1].allocation.clone(),
                outcome: Outcome::Rejected,
            },
        ];
        assert!(
            scheduler
                .poll(&nodes, "a", "s", &receipts)
                .unwrap()
                .is_empty()
        );
        assert_eq!(scheduler.active[0].phase, Phase::Reserving);
        scheduler.active[0].deadline = Some(Instant::now());
        let release = scheduler.poll(&nodes, "a", "s", &[]).unwrap();
        assert_eq!(release.len(), 1);
        assert_eq!(release[0].allocation, first);
        assert!(matches!(release[0].action, Action::Cancel));
        assert_eq!(scheduler.active[0].phase, Phase::Recovering);
        let next = scheduler
            .poll(
                &nodes,
                "a",
                "s",
                &[Receipt {
                    allocation: first,
                    outcome: Outcome::Released,
                }],
            )
            .unwrap();
        assert_eq!(next.len(), 2);
        assert!(next.iter().all(|o| o.allocation.generation==2 && matches!(o.action,Action::Reserve{..})));
        scheduler.tick(&nodes, Some(("a", "s", &receipts))).unwrap();
        assert!(
            scheduler.active[0]
                .assignments
                .iter()
                .all(|b| b.stage == Stage::Requested)
        );
    }
}
