use super::store::Store;
use super::{
    Action, Allocation, MAX_UNITS, Node, Nodes, Order, Outcome, Placement, PlacementMode, Receipt,
    UnitResources,
};
use crate::config::valid_id;
use crate::console::Command;
use crate::control::{LEASE, identifier};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    fallback: Option<String>,
    #[serde(skip)]
    fence: Option<Instant>,
}

/// Why a pending job has not been placed yet. Kept in memory only; every
/// scheduling round recomputes it from the current nodes and balances.
#[derive(Debug, Clone, PartialEq)]
struct Wait {
    reason: &'static str,
    blocked: Option<Value>,
}

impl Wait {
    fn simple(reason: &'static str) -> Self {
        Self {
            reason,
            blocked: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Job {
    pub job_id: String,
    run_id: String,
    generation: u64,
    capability: String,
    units: u8,
    #[serde(default = "super::default_pool")]
    pool: String,
    #[serde(default)]
    placement: Placement,
    #[serde(default)]
    per_unit: UnitResources,
    pub phase: Phase,
    assignments: Vec<Binding>,
    previous: Vec<Binding>,
    rejected: Vec<(u8, String)>,
    #[serde(skip)]
    deadline: Option<Instant>,
    #[serde(skip)]
    wait: Option<Wait>,
}

impl Job {
    pub fn valid(&self) -> bool {
        valid_id(&self.job_id)
            && valid_id(&self.run_id)
            && valid_id(&self.capability)
            && valid_id(&self.pool)
            && self.placement.valid()
            && self.per_unit.valid()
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
        self.wait = None;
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

    fn labels_match(&self, node: &Node) -> bool {
        self.placement
            .labels
            .iter()
            .all(|(key, value)| node.resources.labels.get(key) == Some(value))
    }

    fn hard_match(&self, node: &Node) -> bool {
        node.resources.pool == self.pool
            && node.resources.capabilities.contains(&self.capability)
            && self.labels_match(node)
    }

    /// Pick the lowest stable Worker ID that satisfies every hard constraint
    /// and has room for one unit. F03b replaces this ordering with algorithms.
    fn select(
        &self,
        unit: u8,
        nodes: &Nodes,
        free: &BTreeMap<String, UnitResources>,
    ) -> Option<Binding> {
        let available = |id: &str, node: &Node| {
            self.hard_match(node)
                && !self
                    .rejected
                    .iter()
                    .any(|(rejected_unit, worker)| *rejected_unit == unit && worker == id)
                && free
                    .get(id)
                    .is_some_and(|balance| self.per_unit.fits(balance))
        };
        let binding = |id: &str, node: &Node, fallback: Option<&str>| Binding {
            unit,
            worker: id.to_owned(),
            session: node.session.clone(),
            stage: Stage::Requested,
            fallback: fallback.map(str::to_owned),
            fence: None,
        };
        let preferred = |id: &String| self.placement.worker_ids.contains(id);
        match self.placement.mode {
            PlacementMode::Auto => nodes
                .iter()
                .find(|(id, node)| available(id, node))
                .map(|(id, node)| binding(id, node, None)),
            PlacementMode::Required => nodes
                .iter()
                .find(|(id, node)| preferred(id) && available(id, node))
                .map(|(id, node)| binding(id, node, None)),
            PlacementMode::Preferred => {
                if let Some((id, node)) = nodes
                    .iter()
                    .find(|(id, node)| preferred(id) && available(id, node))
                {
                    Some(binding(id, node, None))
                } else {
                    let (id, node) = nodes
                        .iter()
                        .find(|(id, node)| !preferred(id) && available(id, node))?;
                    let preferred_eligible = nodes.iter().any(|(id, node)| {
                        preferred(id)
                            && self.hard_match(node)
                            && !self.rejected.iter().any(|(rejected_unit, worker)| {
                                *rejected_unit == unit && worker == id
                            })
                    });
                    let reason = if preferred_eligible {
                        "preferred_insufficient_resources"
                    } else {
                        "preferred_unavailable"
                    };
                    Some(binding(id, node, Some(reason)))
                }
            }
        }
    }

    /// Describe the first hard filter that removed every online Worker, or
    /// list each remaining Worker's free balance when capacity was the blocker.
    fn diagnose(&self, nodes: &Nodes, free: &BTreeMap<String, UnitResources>) -> Wait {
        if nodes.is_empty() {
            return Wait::simple("no_available_worker");
        }
        let in_pool: Vec<(&String, &Node)> = nodes
            .iter()
            .filter(|(_, node)| node.resources.pool == self.pool)
            .collect();
        if in_pool.is_empty() {
            return Wait::simple("pool_unavailable");
        }
        let named: Vec<(&String, &Node)> = match self.placement.mode {
            PlacementMode::Required => in_pool
                .into_iter()
                .filter(|(id, _)| self.placement.worker_ids.contains(id))
                .collect(),
            PlacementMode::Auto | PlacementMode::Preferred => in_pool,
        };
        if named.is_empty() {
            return Wait::simple("placement_unavailable");
        }
        let capable: Vec<(&String, &Node)> = named
            .into_iter()
            .filter(|(_, node)| node.resources.capabilities.contains(&self.capability))
            .collect();
        if capable.is_empty() {
            return Wait::simple("capability_unavailable");
        }
        let labelled: Vec<(&String, &Node)> = capable
            .into_iter()
            .filter(|(_, node)| self.labels_match(node))
            .collect();
        if labelled.is_empty() {
            return Wait::simple("labels_unavailable");
        }
        let balances: Vec<_> = labelled
            .iter()
            .map(|(id, _)| {
                let balance = free
                    .get(id.as_str())
                    .copied()
                    .unwrap_or(UnitResources::ZERO);
                let mut short = Vec::new();
                if balance.slots < self.per_unit.slots {
                    short.push("slots");
                }
                if balance.cpu_millis < self.per_unit.cpu_millis {
                    short.push("cpuMillis");
                }
                if balance.memory_mib < self.per_unit.memory_mib {
                    short.push("memoryMiB");
                }
                json!({"worker": id, "free": balance, "short": short})
            })
            .collect();
        Wait {
            reason: "insufficient_resources",
            blocked: Some(json!({"required": self.per_unit, "nodes": balances})),
        }
    }

    fn plan(&mut self, nodes: &Nodes, free: &mut BTreeMap<String, UnitResources>, now: Instant) {
        if !matches!(self.phase, Phase::Pending | Phase::Reserving) {
            return;
        }
        if self.assignments.len() == self.units as usize {
            return;
        }
        let mut additions: Vec<Binding> = Vec::new();
        let mut complete = true;
        for unit in 0..self.units {
            if self.assignments.iter().any(|b| b.unit == unit) {
                continue;
            }
            let Some(binding) = self.select(unit, nodes, free) else {
                complete = false;
                break;
            };
            let Some(balance) = free
                .get(&binding.worker)
                .and_then(|balance| balance.checked_sub(&self.per_unit))
            else {
                complete = false;
                break;
            };
            free.insert(binding.worker.clone(), balance);
            additions.push(binding);
        }
        if complete {
            self.assignments.extend(additions);
            self.phase = Phase::Reserving;
            self.deadline.get_or_insert(now + DECISION_TIMEOUT);
            self.wait = None;
            return;
        }
        // Do not reserve a partial group on initial placement.
        for binding in &additions {
            if let Some(balance) = free.get_mut(&binding.worker) {
                *balance = balance.saturating_add(&self.per_unit);
            }
        }
        if self.phase == Phase::Pending {
            self.wait = Some(self.diagnose(nodes, free));
        }
    }

    fn orders(&self, worker: &str, session: &str, out: &mut Vec<Order>) {
        for b in &self.assignments {
            if b.worker != worker || b.session != session {
                continue;
            }
            let action = match (self.phase, b.stage) {
                (Phase::Reserving, Stage::Requested) => Action::Reserve {
                    capability: self.capability.clone(),
                    resources: self.per_unit,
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

    fn event(&self) -> Value {
        let mut event = json!({"event":"job","job_id":self.job_id,"run_id":self.run_id,"generation":self.generation,
            "state":self.phase,"capability":self.capability,"units":self.units,"pool":self.pool,
            "placement":self.placement,"perUnit":self.per_unit,
            "assignments":self.assignments,"previous":self.previous,"rejected":self.rejected});
        if self.phase == Phase::Pending
            && let Some(wait) = &self.wait
        {
            event["reason"] = json!(wait.reason);
            if let Some(blocked) = &wait.blocked {
                event["blocked"] = blocked.clone();
            }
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
        let mut free: BTreeMap<String, UnitResources> = nodes
            .iter()
            .map(|(id, node)| (id.clone(), node.resources.capacity()))
            .collect();
        for job in &mut self.active {
            let before = job.clone();
            if let Some((id, session, receipts)) = report {
                for receipt in receipts {
                    job.apply(id, session, receipt);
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
                    let balance = free.get_mut(&b.worker).unwrap();
                    *balance = balance
                        .checked_sub(&job.per_unit)
                        .ok_or("resource accounting error")?;
                }
            }
        }
        self.active.retain(|job| job.phase != Phase::Cancelled);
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
        orders.sort_by_key(|order| !matches!(order.action, Action::Cancel));
        Ok(orders)
    }

    pub fn handle(&mut self, cmd: &Command, nodes: &Nodes) -> Result<Value, &'static str> {
        self.tick(nodes, None)?;
        let id = match cmd {
            Command::Health => {
                return Ok(json!({"event":"health","active":self.active.len(),
                "pending":self.active.iter().filter(|j| j.phase==Phase::Pending).count()}));
            }
            Command::Submit(request) => {
                if let Some(job) = self.store.get(&request.id)? {
                    if job.units != request.units
                        || job.capability != request.capability
                        || job.pool != request.pool
                        || job.placement != request.placement
                        || job.per_unit != request.per_unit
                    {
                        return Ok(rejected(&request.id, "job_conflict"));
                    }
                    return Ok(self
                        .active
                        .iter()
                        .find(|active| active.job_id == request.id)
                        .map_or_else(|| job.event(), Job::event));
                }
                if !(1..=MAX_UNITS).contains(&request.units)
                    || !valid_id(&request.capability)
                    || !valid_id(&request.pool)
                    || !request.placement.valid()
                    || !request.per_unit.valid()
                {
                    return Ok(rejected(&request.id, "invalid_job"));
                }
                if self.active.len() >= self.limit {
                    return Ok(rejected(&request.id, "queue_full"));
                }
                let job = Job {
                    job_id: request.id.clone(),
                    run_id: identifier()?,
                    generation: 1,
                    capability: request.capability.clone(),
                    units: request.units,
                    pool: request.pool.clone(),
                    placement: request.placement.clone(),
                    per_unit: request.per_unit,
                    phase: Phase::Pending,
                    assignments: vec![],
                    previous: vec![],
                    rejected: vec![],
                    deadline: None,
                    wait: None,
                };
                self.store.save(&job)?;
                self.active.push(job);
                self.tick(nodes, None)?;
                &request.id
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
        if let Some(job) = self.active.iter().find(|job| job.job_id == *id) {
            return Ok(job.event());
        }
        Ok(self
            .store
            .get(id)?
            .map_or_else(|| rejected(id, "job_not_found"), |job| job.event()))
    }
}

fn rejected(id: &str, reason: &str) -> Value {
    json!({"event":"rejected","job_id":id,"reason":reason})
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::console::Submit;
    use crate::dispatch::Resources;

    type NodeSpec<'a> = (
        &'a str,
        u8,
        u32,
        u64,
        &'a str,
        &'a [&'a str],
        &'a [(&'a str, &'a str)],
    );

    fn nodes(entries: &[NodeSpec<'_>]) -> Nodes {
        entries
            .iter()
            .map(|(id, slots, cpu, memory, pool, capabilities, labels)| {
                (
                    (*id).to_owned(),
                    Node {
                        session: format!("session-{id}"),
                        resources: Resources {
                            slots: *slots,
                            capabilities: capabilities.iter().map(|c| (*c).to_owned()).collect(),
                            pool: (*pool).to_owned(),
                            labels: labels
                                .iter()
                                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                                .collect(),
                            cpu_millis: *cpu,
                            memory_mib: *memory,
                        },
                    },
                )
            })
            .collect()
    }

    fn submit(id: &str, units: u8, capability: &str) -> Submit {
        Submit {
            id: id.into(),
            units,
            capability: capability.into(),
            pool: "default".into(),
            placement: Placement::default(),
            per_unit: UnitResources::default(),
        }
    }

    fn submit_reason(nodes: &Nodes, configure: impl FnOnce(&mut Submit)) -> Value {
        let tmp = tempfile::tempdir().unwrap();
        let mut scheduler = Scheduler::open(&tmp.path().join("jobs.db"), 16).unwrap();
        let mut request = submit("job", 1, "probe");
        configure(&mut request);
        scheduler.handle(&Command::Submit(request), nodes).unwrap()
    }

    #[test]
    fn reservation_timeout_cancels_successes_before_new_attempt() {
        let tmp = tempfile::tempdir().unwrap();
        let mut scheduler = Scheduler::open(&tmp.path().join("jobs.db"), 1).unwrap();
        let nodes = nodes(&[("a", 2, 4000, 4096, "default", &["probe"], &[])]);
        scheduler
            .handle(&Command::Submit(submit("job", 2, "probe")), &nodes)
            .unwrap();
        let orders = scheduler.poll(&nodes, "a", "session-a", &[]).unwrap();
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
                .poll(&nodes, "a", "session-a", &receipts)
                .unwrap()
                .is_empty()
        );
        assert_eq!(scheduler.active[0].phase, Phase::Reserving);
        scheduler.active[0].deadline = Some(Instant::now());
        let release = scheduler.poll(&nodes, "a", "session-a", &[]).unwrap();
        assert_eq!(release.len(), 1);
        assert_eq!(release[0].allocation, first);
        assert!(matches!(release[0].action, Action::Cancel));
        assert_eq!(scheduler.active[0].phase, Phase::Recovering);
        let next = scheduler
            .poll(
                &nodes,
                "a",
                "session-a",
                &[Receipt {
                    allocation: first,
                    outcome: Outcome::Released,
                }],
            )
            .unwrap();
        assert_eq!(next.len(), 2);
        assert!(
            next.iter()
                .all(|o| o.allocation.generation == 2 && matches!(o.action, Action::Reserve { .. }))
        );
        scheduler
            .tick(&nodes, Some(("a", "session-a", &receipts)))
            .unwrap();
        assert!(
            scheduler.active[0]
                .assignments
                .iter()
                .all(|b| b.stage == Stage::Requested)
        );
    }

    #[test]
    fn preferred_falls_back_only_after_named_workers_are_full() {
        let tmp = tempfile::tempdir().unwrap();
        let mut scheduler = Scheduler::open(&tmp.path().join("jobs.db"), 8).unwrap();
        let nodes = nodes(&[
            (
                "a",
                2,
                4000,
                4096,
                "default",
                &["probe"],
                &[("zone", "east")],
            ),
            (
                "b",
                2,
                4000,
                4096,
                "default",
                &["probe"],
                &[("zone", "east")],
            ),
        ]);
        let mut preferred = submit("preferred", 1, "probe");
        preferred.placement = Placement {
            mode: PlacementMode::Preferred,
            worker_ids: vec!["a".into()],
            labels: BTreeMap::new(),
        };
        let mut required = preferred.clone();
        required.id = "required".into();
        required.placement.mode = PlacementMode::Required;
        required.placement.labels = BTreeMap::from([("zone".into(), "east".into())]);

        // Fill A first with a job that may use any Worker in the pool.
        let filled = scheduler
            .handle(&Command::Submit(submit("filled", 2, "probe")), &nodes)
            .unwrap();
        assert_eq!(filled["assignments"][0]["worker"], "a");
        let fallback = scheduler
            .handle(&Command::Submit(preferred), &nodes)
            .unwrap();
        assert_eq!(fallback["assignments"][0]["worker"], "b");
        assert_eq!(
            fallback["assignments"][0]["fallback"],
            "preferred_insufficient_resources"
        );

        // A is full, B is a valid candidate but is not in the strict allowlist.
        let strict = scheduler
            .handle(&Command::Submit(required), &nodes)
            .unwrap();
        assert_eq!(strict["state"], "Pending");
        assert_eq!(strict["reason"], "insufficient_resources");
        assert_eq!(strict["blocked"]["nodes"].as_array().unwrap().len(), 1);
        assert_eq!(strict["blocked"]["nodes"][0]["worker"], "a");
        assert_eq!(strict["blocked"]["nodes"][0]["short"], json!(["slots"]));

        // Releasing the filler reopens A for the strict job without moving the
        // preferred job that is already running on its fallback.
        let filler = scheduler.active[0].clone();
        let receipts: Vec<_> = filler
            .assignments
            .iter()
            .map(|binding| Receipt {
                allocation: Allocation {
                    run_id: filler.run_id.clone(),
                    generation: filler.generation,
                    unit: binding.unit,
                },
                outcome: Outcome::Released,
            })
            .collect();
        scheduler
            .handle(&Command::Cancel("filled".into()), &nodes)
            .unwrap();
        scheduler
            .tick(&nodes, Some(("a", "session-a", &receipts)))
            .unwrap();
        assert!(scheduler.active.iter().all(|job| job.job_id != "filled"));
        let strict = scheduler
            .active
            .iter()
            .find(|job| job.job_id == "required")
            .unwrap();
        assert_eq!(strict.assignments[0].worker, "a");
        let preferred = scheduler
            .active
            .iter()
            .find(|job| job.job_id == "preferred")
            .unwrap();
        assert_eq!(preferred.assignments[0].worker, "b");
        assert_eq!(preferred.generation, 1);
    }

    #[test]
    fn placement_diagnostics_name_the_blocking_constraint() {
        let nodes = nodes(&[
            (
                "a",
                2,
                4000,
                4096,
                "production",
                &["probe"],
                &[("zone", "east")],
            ),
            ("b", 2, 4000, 4096, "staging", &["probe"], &[]),
        ]);
        assert_eq!(
            submit_reason(&Nodes::new(), |_| {})["reason"],
            "no_available_worker"
        );
        assert_eq!(
            submit_reason(&nodes, |request| request.pool = "nowhere".into())["reason"],
            "pool_unavailable"
        );
        assert_eq!(
            submit_reason(&nodes, |request| {
                request.pool = "production".into();
                request.capability = "missing".into();
            })["reason"],
            "capability_unavailable"
        );
        assert_eq!(
            submit_reason(&nodes, |request| {
                request.pool = "production".into();
                request.placement.labels = BTreeMap::from([("zone".into(), "west".into())]);
            })["reason"],
            "labels_unavailable"
        );
        assert_eq!(
            submit_reason(&nodes, |request| {
                request.pool = "production".into();
                request.placement.mode = PlacementMode::Required;
                request.placement.worker_ids = vec!["b".into()];
            })["reason"],
            "placement_unavailable"
        );
        let blocked = submit_reason(&nodes, |request| {
            request.pool = "production".into();
            request.placement.mode = PlacementMode::Required;
            request.placement.worker_ids = vec!["a".into()];
            request.per_unit = UnitResources {
                slots: 1,
                cpu_millis: 5000,
                memory_mib: 1024,
            };
        });
        assert_eq!(blocked["reason"], "insufficient_resources");
        assert_eq!(blocked["blocked"]["required"]["cpuMillis"], 5000);
        assert_eq!(blocked["blocked"]["nodes"][0]["worker"], "a");
        assert_eq!(
            blocked["blocked"]["nodes"][0]["short"],
            json!(["cpuMillis"])
        );
        assert_eq!(blocked["blocked"]["nodes"][0]["free"]["cpuMillis"], 4000);

        // A preferred Worker that cannot match the pool hard constraints is
        // recorded as unavailable, and another eligible Worker is used.
        let fallback = submit_reason(&nodes, |request| {
            request.pool = "production".into();
            request.placement.mode = PlacementMode::Preferred;
            request.placement.worker_ids = vec!["b".into()];
        });
        assert_eq!(fallback["assignments"][0]["worker"], "a");
        assert_eq!(
            fallback["assignments"][0]["fallback"],
            "preferred_unavailable"
        );
    }

    #[test]
    fn legacy_f03_job_records_gain_default_scheduling_fields() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("jobs.db");
        drop(Scheduler::open(&path, 8).unwrap());
        let connection = rusqlite::Connection::open(&path).unwrap();
        connection
            .execute(
                "INSERT INTO jobs(job_id,active,record) VALUES(?1,1,?2)",
                rusqlite::params![
                    "legacy",
                    r#"{"job_id":"legacy","run_id":"0123456789abcdef0123456789abcdef","generation":1,"capability":"probe","units":1,"phase":"Pending","assignments":[],"previous":[],"rejected":[]}"#
                ],
            )
            .unwrap();
        drop(connection);
        let scheduler = Scheduler::open(&path, 8).unwrap();
        let job = &scheduler.active[0];
        assert_eq!(job.job_id, "legacy");
        assert_eq!(job.pool, "default");
        assert_eq!(job.placement, Placement::default());
        assert_eq!(job.per_unit, UnitResources::default());
        assert!(job.valid());
    }
}
