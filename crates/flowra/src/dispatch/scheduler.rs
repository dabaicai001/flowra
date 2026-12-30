use super::store::Store;
use super::{
    Action, AlgorithmRef, Allocation, Candidate, EXCHANGE, MAX_UNITS, Node, Nodes, Order, Outcome,
    PLUGIN, Placement, PlacementMode, Priority, Receipt, UnitResources,
};
use crate::config::valid_id;
use crate::console::{Command, Submit};
use crate::control::{LEASE, identifier};
use crate::plugin::{PluginArtifact, PluginError, PluginRun};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::Path;
use tokio::time::{Duration, Instant};

const DECISION_TIMEOUT: Duration = Duration::from_secs(4);

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TerminalNotice {
    pub sync_id: Option<String>,
    pub job_id: String,
    pub state: &'static str,
}

fn unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum Phase {
    Pending,
    Reserving,
    Starting,
    Running,
    Recovering,
    Cancelling,
    Cancelled,
    Completed,
    Failed,
}

impl Phase {
    pub(super) fn is_terminal(self) -> bool {
        matches!(self, Self::Cancelled | Self::Completed | Self::Failed)
    }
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
    #[serde(skip)]
    port: Option<u16>,
    #[serde(skip)]
    connecting: bool,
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
    pub(super) run_id: String,
    generation: u64,
    capability: String,
    units: u8,
    #[serde(default = "super::default_pool")]
    pool: String,
    #[serde(default)]
    placement: Placement,
    #[serde(default)]
    per_unit: UnitResources,
    #[serde(default)]
    priority: Priority,
    #[serde(default)]
    algorithm: AlgorithmRef,
    #[serde(default = "super::default_plugin_timeout_ms")]
    timeout_ms: u64,
    #[serde(default)]
    enqueued_at_ms: u64,
    #[serde(default)]
    cursor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    plugin: Option<PluginRun>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) sync_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    result: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    error: Option<PluginError>,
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
    fn matches_submit(&self, request: &Submit) -> bool {
        self.units == request.units
            && self.capability == request.capability
            && self.pool == request.pool
            && self.placement == request.placement
            && self.per_unit == request.per_unit
            && self.priority == request.priority
            && self.algorithm == request.algorithm
            && self.timeout_ms == request.timeout_ms
            && self.plugin == request.plugin
            && self.sync_id == request.sync_id
    }

    pub fn valid(&self) -> bool {
        valid_id(&self.job_id)
            && valid_id(&self.run_id)
            && valid_id(&self.capability)
            && (self.capability != EXCHANGE || self.units == 2)
            && valid_id(&self.pool)
            && self.placement.valid()
            && self.per_unit.valid()
            && self.algorithm.valid()
            && super::valid_plugin_timeout(self.timeout_ms)
            && (1..=MAX_UNITS).contains(&self.units)
            && self.generation > 0
            && self
                .sync_id
                .as_deref()
                .is_none_or(|id| valid_id(id) && self.plugin.is_some())
            && match (&self.plugin, self.capability.as_str()) {
                (Some(run), PLUGIN) => {
                    self.units == 1
                        && run.plugin.valid()
                        && !run.operation.is_empty()
                        && run.operation.len() <= 128
                        && run
                            .operation
                            .chars()
                            .all(|c| c.is_ascii_lowercase() || c == '_')
                }
                (None, PLUGIN) => false,
                (Some(_), _) => false,
                (None, _) => true,
            }
            && (!matches!(self.phase, Phase::Completed) || self.result.is_some())
            && (!matches!(self.phase, Phase::Failed) || self.error.is_some())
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

    pub(super) fn authorizes(&self, fence: &super::PluginFence, amount: UnitResources) -> bool {
        self.run_id == fence.allocation.run_id
            && self.generation == fence.allocation.generation
            && matches!(self.phase, Phase::Starting | Phase::Running)
            && self.sync_id == fence.sync_id
            && self.plugin.as_ref() == Some(&fence.run)
            && self.timeout_ms == fence.timeout_ms
            && self.per_unit == amount
            && self.assignments.iter().any(|binding| {
                binding.worker == fence.worker
                    && binding.session == fence.session
                    && binding.unit == fence.allocation.unit
                    && matches!(
                        (self.phase, binding.stage),
                        (Phase::Starting, Stage::Reserved) | (Phase::Running, Stage::Running)
                    )
            })
    }

    fn release(&mut self, phase: Phase) {
        self.previous = self.assignments.clone();
        self.deadline = None;
        self.wait = None;
        self.phase = phase;
    }

    fn waited_ms(&self, now_ms: u64) -> u64 {
        now_ms.saturating_sub(self.enqueued_at_ms)
    }

    fn effective_priority(&self, now_ms: u64) -> Priority {
        self.priority.promoted(self.waited_ms(now_ms))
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
        match &receipt.outcome {
            Outcome::Reserved => self.assignments[index].stage = Stage::Reserved,
            Outcome::Running => self.assignments[index].stage = Stage::Running,
            Outcome::Listening { port } => {
                self.assignments[index].port = Some(*port);
                self.assignments[index].connecting = true;
            }
            Outcome::Connecting => self.assignments[index].connecting = true,
            Outcome::Rejected => {
                self.assignments.remove(index);
                self.rejected.push((key.unit, worker.to_owned()));
            }
            Outcome::Failed => self.release(Phase::Recovering),
            Outcome::Completed { result } => {
                self.result = Some(result.clone());
                self.error = None;
                self.deadline = None;
                self.wait = None;
                self.phase = Phase::Completed;
            }
            Outcome::PluginFailed { error } => {
                self.error = Some(error.clone());
                self.result = None;
                self.deadline = None;
                self.wait = None;
                self.phase = Phase::Failed;
            }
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
            Phase::Completed | Phase::Failed | Phase::Cancelled => {}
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
            && self
                .plugin
                .as_ref()
                .is_none_or(|run| node.resources.plugins.contains(&run.plugin))
            && self.labels_match(node)
    }

    // An exchange needs two distinct, mutually trusted nodes. Check the
    // second endpoint before committing to a first choice, including re-plans.
    fn has_peer(
        &self,
        id: &str,
        nodes: &Nodes,
        free: &BTreeMap<String, UnitResources>,
        additions: &[Binding],
    ) -> bool {
        let peers = &nodes[id].resources.exchange_peers;
        let trusts = |other: &str| {
            other != id
                && peers.iter().any(|p| p == other)
                && nodes
                    .get(other)
                    .is_some_and(|n| n.resources.exchange_peers.iter().any(|p| p == id))
        };
        if let Some(fixed) = self.assignments.iter().chain(additions).next() {
            return trusts(&fixed.worker);
        }
        peers.iter().any(|other| {
            trusts(other)
                && nodes.get(other).is_some_and(|node| !node.draining)
                && self.hard_match(&nodes[other])
                && (self.placement.mode != PlacementMode::Required
                    || self.placement.worker_ids.contains(other))
                && free
                    .get(other)
                    .is_some_and(|amount| self.per_unit.fits(amount))
                && !self
                    .rejected
                    .iter()
                    .any(|(unit, worker)| *unit == 1 && worker == other)
        })
    }

    fn candidates<'a>(
        &self,
        unit: u8,
        nodes: &'a Nodes,
        free: &BTreeMap<String, UnitResources>,
        additions: &[Binding],
    ) -> Vec<(&'a String, &'a Node, Candidate)> {
        nodes
            .iter()
            .filter_map(|(id, node)| {
                if !self.hard_match(node)
                    || node.draining
                    || (self.capability == EXCHANGE && !self.has_peer(id, nodes, free, additions))
                    || self
                        .rejected
                        .iter()
                        .any(|(rejected_unit, worker)| *rejected_unit == unit && worker == id)
                {
                    return None;
                }
                let remaining = free.get(id)?.checked_sub(&self.per_unit)?;
                let job_units = self
                    .assignments
                    .iter()
                    .chain(additions)
                    .filter(|binding| &binding.worker == id)
                    .count() as u32;
                Some((
                    id,
                    node,
                    Candidate {
                        worker: id.clone(),
                        capacity: node.resources.capacity(),
                        remaining,
                        job_units,
                    },
                ))
            })
            .collect()
    }

    /// Pick a Worker for one unit. Placement tiers are resolved before the
    /// algorithm runs, so an algorithm can only reorder eligible candidates.
    fn select(
        &self,
        unit: u8,
        nodes: &Nodes,
        free: &BTreeMap<String, UnitResources>,
        additions: &[Binding],
        cursor: &mut Option<String>,
    ) -> Result<Option<Binding>, &'static str> {
        let candidates = self.candidates(unit, nodes, free, additions);
        let preferred = |id: &str| self.placement.worker_ids.iter().any(|worker| worker == id);
        let (tier, fallback): (Vec<_>, Option<&str>) = match self.placement.mode {
            PlacementMode::Auto => (candidates, None),
            PlacementMode::Required => (
                candidates
                    .into_iter()
                    .filter(|(id, _, _)| preferred(id.as_str()))
                    .collect(),
                None,
            ),
            PlacementMode::Preferred => {
                let (named, others): (Vec<_>, Vec<_>) = candidates
                    .into_iter()
                    .partition(|(id, _, _)| preferred(id.as_str()));
                if !named.is_empty() {
                    (named, None)
                } else if !others.is_empty() {
                    let preferred_eligible = nodes.iter().any(|(id, node)| {
                        preferred(id.as_str())
                            && self.hard_match(node)
                            && !node.draining
                            && !self.rejected.iter().any(|(rejected_unit, worker)| {
                                *rejected_unit == unit && worker == id
                            })
                    });
                    let reason = if preferred_eligible {
                        "preferred_insufficient_resources"
                    } else {
                        "preferred_unavailable"
                    };
                    (others, Some(reason))
                } else {
                    (Vec::new(), None)
                }
            }
        };
        if tier.is_empty() {
            return Ok(None);
        }
        let snapshot: Vec<Candidate> = tier
            .iter()
            .map(|(_, _, candidate)| candidate.clone())
            .collect();
        let Some(choice) = self.algorithm.select(&snapshot, cursor.as_deref())? else {
            return Ok(None);
        };
        let Some((id, node, _)) = tier
            .iter()
            .find(|(id, _, _)| id.as_str() == choice.as_str())
        else {
            return Err("algorithm_invalid_result");
        };
        if self.algorithm.id == "round_robin" {
            *cursor = Some(choice);
        }
        Ok(Some(Binding {
            unit,
            worker: id.to_string(),
            session: node.session.clone(),
            stage: Stage::Requested,
            fallback: fallback.map(str::to_owned),
            fence: None,
            port: None,
            connecting: false,
        }))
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
        let compatible: Vec<(&String, &Node)> = capable
            .into_iter()
            .filter(|(_, node)| {
                self.plugin
                    .as_ref()
                    .is_none_or(|run| node.resources.plugins.contains(&run.plugin))
            })
            .collect();
        if compatible.is_empty() {
            return Wait::simple("plugin_unavailable");
        }
        let labelled: Vec<(&String, &Node)> = compatible
            .into_iter()
            .filter(|(_, node)| self.labels_match(node))
            .collect();
        if labelled.is_empty() {
            return Wait::simple("labels_unavailable");
        }
        let labelled: Vec<(&String, &Node)> = labelled
            .into_iter()
            .filter(|(_, node)| !node.draining)
            .collect();
        if labelled.is_empty() {
            return Wait::simple("node_draining");
        }
        if self.capability == EXCHANGE
            && !labelled
                .iter()
                .any(|(id, _)| self.has_peer(id, nodes, free, &[]))
        {
            return Wait::simple("exchange_peer_unavailable");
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

    fn plan(
        &mut self,
        nodes: &Nodes,
        free: &mut BTreeMap<String, UnitResources>,
        now: Instant,
    ) -> Result<(), &'static str> {
        if !matches!(self.phase, Phase::Pending | Phase::Reserving) {
            return Ok(());
        }
        if self.assignments.len() == self.units as usize {
            return Ok(());
        }
        let mut cursor = self.cursor.clone();
        let mut additions: Vec<Binding> = Vec::new();
        let mut complete = true;
        for unit in 0..self.units {
            if self.assignments.iter().any(|b| b.unit == unit) {
                continue;
            }
            let Some(binding) = self.select(unit, nodes, free, &additions, &mut cursor)? else {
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
            self.cursor = cursor;
            self.wait = None;
            return Ok(());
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
        Ok(())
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
                (Phase::Starting | Phase::Running, _) if self.capability == EXCHANGE => {
                    let Some(other) = self.assignments.iter().find(|a| a.unit != b.unit) else {
                        continue;
                    };
                    if b.connecting || b.stage == Stage::Running {
                        Action::Inspect
                    } else if b.unit == 1 {
                        Action::Listen {
                            peer: other.worker.clone(),
                        }
                    } else if let Some(port) = other.port {
                        Action::Send {
                            peer: other.worker.clone(),
                            port,
                        }
                    } else {
                        continue;
                    }
                }
                (Phase::Running, Stage::Running) if self.capability == PLUGIN => {
                    Action::InspectPlugin
                }
                (Phase::Starting, Stage::Reserved) if self.capability == PLUGIN => {
                    let Some(run) = &self.plugin else {
                        continue;
                    };
                    Action::StartPlugin {
                        job_id: self.job_id.clone(),
                        sync_id: self.sync_id.clone(),
                        run: run.clone(),
                        timeout_ms: self.timeout_ms,
                    }
                }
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

    fn event(&self, now_ms: u64) -> Value {
        let mut event = json!({"event":"job","job_id":self.job_id,"run_id":self.run_id,"generation":self.generation,
            "state":self.phase,"capability":self.capability,"units":self.units,"pool":self.pool,
            "placement":self.placement,"perUnit":self.per_unit,
            "priority":self.priority,"effectivePriority":self.effective_priority(now_ms),
            "timeoutMs":self.timeout_ms,
            "enqueuedAtMs":self.enqueued_at_ms,"waitedMs":self.waited_ms(now_ms),
            "algorithm":self.algorithm,"cursor":self.cursor,
            "assignments":self.assignments,"previous":self.previous,"rejected":self.rejected});
        if let Some(run) = &self.plugin {
            event["plugin"] = json!(run.plugin);
            event["operation"] = json!(run.operation);
        }
        if let Some(sync_id) = &self.sync_id {
            event["sync_id"] = json!(sync_id);
        }
        if let Some(result) = &self.result {
            event["result"] = result.clone();
        }
        if let Some(error) = &self.error {
            event["error"] = json!(error);
        }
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
    needs_reload: bool,
    terminals: Vec<TerminalNotice>,
    changed: bool,
}

impl Scheduler {
    pub fn open(path: &Path, limit: usize) -> Result<Self, &'static str> {
        Self::from_store(Store::open(path)?, limit)
    }

    pub fn open_shared(
        shared: std::sync::Arc<crate::storage::SharedBackend>,
        limit: usize,
    ) -> Result<Self, &'static str> {
        Self::from_store(Store::open_shared(shared)?, limit)
    }

    fn from_store(store: Store, limit: usize) -> Result<Self, &'static str> {
        let active = Self::load_active(&store, limit)?;
        Ok(Self {
            store,
            active,
            limit,
            needs_reload: false,
            terminals: Vec::new(),
            changed: false,
        })
    }

    /// Drain terminal transitions that were committed by earlier operations.
    /// Notices are only recorded after the corresponding store commit succeeds.
    pub(crate) fn take_terminals(&mut self) -> Vec<TerminalNotice> {
        std::mem::take(&mut self.terminals)
    }

    /// Whether any scheduling state changed since the last drain.
    pub(crate) fn take_changed(&mut self) -> bool {
        std::mem::take(&mut self.changed)
    }

    fn record_terminal(&mut self, jobs: &[Job]) {
        for job in jobs {
            if job.phase.is_terminal() {
                self.terminals.push(TerminalNotice {
                    sync_id: job.sync_id.clone(),
                    job_id: job.job_id.clone(),
                    state: match job.phase {
                        Phase::Completed => "Completed",
                        Phase::Failed => "Failed",
                        Phase::Cancelled => "Cancelled",
                        _ => "Unknown",
                    },
                });
            }
        }
    }

    fn load_active(store: &Store, limit: usize) -> Result<Vec<Job>, &'static str> {
        if limit > 1024 {
            return Err("dispatch supports at most 1024 active jobs");
        }
        let mut active = store.active(limit)?;
        let now_ms = unix_ms().max(1);
        let mut recovered = Vec::new();
        for job in &mut active {
            // Records written before F03b had no queue timestamp. Start their
            // wait clock when they are first loaded instead of at the epoch.
            if job.enqueued_at_ms == 0 {
                job.enqueued_at_ms = now_ms;
                recovered.push(job.clone());
            }
            if matches!(
                job.phase,
                Phase::Running | Phase::Starting | Phase::Reserving
            ) {
                job.release(Phase::Recovering);
                recovered.push(job.clone());
            }
        }
        store.save_many(&recovered)?;
        Ok(active)
    }

    /// Mark the in-memory scheduling state untrusted after a failed commit.
    /// The next operation must rebuild it from the last committed store state.
    pub fn invalidate(&mut self) {
        self.needs_reload = true;
    }

    /// Rebuild active jobs from the committed job store. A failed transaction
    /// never becomes scheduling state, and in-flight allocations are fenced
    /// through the normal recovery path.
    pub fn recover(&mut self) -> Result<(), &'static str> {
        self.active = Self::load_active(&self.store, self.limit)?;
        self.needs_reload = false;
        Ok(())
    }

    pub fn needs_recovery(&self) -> bool {
        self.needs_reload
    }

    pub fn tick(
        &mut self,
        nodes: &Nodes,
        report: Option<(&str, &str, &[Receipt])>,
    ) -> Result<bool, &'static str> {
        if self.active.is_empty() {
            return Ok(false);
        }
        // Persist all acknowledgements and placements from this round in one
        // atomic batch before returning any commands. On failure the
        // dispatcher stops serving and the shared store remains unchanged.
        let mut changed = Vec::new();
        let now = Instant::now();
        let now_ms = unix_ms();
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
                changed.push(job.clone());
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
        let terminals: Vec<Job> = self
            .active
            .iter()
            .filter(|job| job.phase.is_terminal())
            .cloned()
            .collect();
        self.active.retain(|job| !job.phase.is_terminal());
        let order = self.scheduling_order(now_ms);
        for index in order {
            let job = &mut self.active[index];
            let count = job.assignments.len();
            job.plan(nodes, &mut free, now)?;
            if job.assignments.len() != count {
                changed.push(job.clone());
            }
        }
        self.store.save_many(&changed)?;
        self.record_terminal(&terminals);
        if !changed.is_empty() {
            self.changed = true;
        }
        Ok(!changed.is_empty())
    }

    fn scheduling_order(&self, now_ms: u64) -> Vec<usize> {
        let mut order: Vec<usize> = (0..self.active.len()).collect();
        order.sort_by(|&left, &right| {
            let left_job = &self.active[left];
            let right_job = &self.active[right];
            right_job
                .effective_priority(now_ms)
                .cmp(&left_job.effective_priority(now_ms))
                .then(left_job.enqueued_at_ms.cmp(&right_job.enqueued_at_ms))
                .then(left_job.run_id.cmp(&right_job.run_id))
        });
        order
    }

    /// Page pending jobs in exactly the order used by tick, independent
    /// of the insertion order (and size) of the persisted job history.
    pub fn queue(&self, offset: usize, now_ms: u64) -> Value {
        const PAGE: usize = 25;
        let pending: Vec<_> = self
            .scheduling_order(now_ms)
            .into_iter()
            .map(|index| &self.active[index])
            .filter(|job| job.phase == Phase::Pending)
            .collect();
        let items: Vec<_> = pending
            .iter()
            .skip(offset)
            .take(PAGE)
            .enumerate()
            .map(|(position, job)| {
                let mut item = job.event(now_ms);
                item["position"] = json!(offset + position + 1);
                item
            })
            .collect();
        let end = offset.saturating_add(items.len());
        json!({"items":items, "total":pending.len(), "snapshotAtMs":now_ms,
               "nextCursor":(end < pending.len()).then(||end.to_string())})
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
        orders.sort_by_key(|order| match order.action {
            Action::Cancel => 0,
            Action::Inspect | Action::InspectPlugin => 2,
            _ => 1,
        });
        // A plugin run carries a bounded request and may return a bounded
        // result. Send at most one StartPlugin per poll so a Batch and the
        // following Poll frame remain well below the control frame limit.
        let mut plugin_started = false;
        orders.retain(|order| {
            if matches!(order.action, Action::StartPlugin { .. }) {
                if plugin_started {
                    return false;
                }
                plugin_started = true;
            }
            true
        });
        Ok(orders)
    }

    /// A pinned job that can only wait because no online Worker advertises
    /// its artifact must still fail explicitly when the catalog confirms the
    /// bytes are gone or tampered. Recoverable catalog errors leave it queued.
    pub fn fail_missing_pinned(
        &mut self,
        check: impl Fn(&PluginArtifact) -> Result<(), PluginError>,
    ) -> Result<bool, &'static str> {
        let mut changed = Vec::new();
        for job in &mut self.active {
            if job.phase != Phase::Pending
                || job
                    .wait
                    .as_ref()
                    .is_none_or(|wait| wait.reason != "plugin_unavailable")
            {
                continue;
            }
            let Some(run) = &job.plugin else {
                continue;
            };
            match check(&run.plugin) {
                Ok(()) => {}
                Err(error)
                    if matches!(
                        error.code.as_str(),
                        "missing_artifact" | "artifact_digest_mismatch"
                    ) =>
                {
                    job.error = Some(error);
                    job.result = None;
                    job.deadline = None;
                    job.wait = None;
                    job.phase = Phase::Failed;
                    changed.push(job.clone());
                }
                Err(_) => {}
            }
        }
        if changed.is_empty() {
            return Ok(false);
        }
        self.store.save_many(&changed)?;
        let failed: Vec<Job> = changed
            .iter()
            .filter(|job| job.phase == Phase::Failed)
            .cloned()
            .collect();
        self.record_terminal(&failed);
        self.changed = true;
        Ok(true)
    }

    pub fn handle(&mut self, cmd: &Command, nodes: &Nodes) -> Result<Value, &'static str> {
        self.tick(nodes, None)?;
        let now_ms = unix_ms();
        let id = match cmd {
            Command::Health => {
                return Ok(json!({"event":"health","active":self.active.len(),
                "pending":self.active.iter().filter(|j| j.phase==Phase::Pending).count()}));
            }
            Command::Submit(request) => {
                if let Some(job) = self.store.get(&request.id)? {
                    if !job.matches_submit(request) {
                        return Ok(rejected(&request.id, "job_conflict"));
                    }
                    return Ok(self
                        .active
                        .iter()
                        .find(|active| active.job_id == request.id)
                        .map_or_else(|| job.event(now_ms), |job| job.event(now_ms)));
                }
                if let Err(reason) = validate_submit_request(request) {
                    return Ok(rejected(&request.id, reason));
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
                    priority: request.priority,
                    algorithm: request.algorithm.clone(),
                    timeout_ms: request.timeout_ms,
                    enqueued_at_ms: unix_ms().max(1),
                    cursor: None,
                    plugin: request.plugin.clone(),
                    sync_id: request.sync_id.clone(),
                    result: None,
                    error: None,
                    phase: Phase::Pending,
                    assignments: vec![],
                    previous: vec![],
                    rejected: vec![],
                    deadline: None,
                    wait: None,
                };
                self.store.save(&job)?;
                self.active.push(job);
                self.changed = true;
                self.tick(nodes, None)?;
                &request.id
            }
            Command::Status(id) => id,
            Command::Cancel(id) => {
                let mut ended = None;
                if let Some(job) = self
                    .active
                    .iter_mut()
                    .find(|job| job.job_id == *id && job.phase != Phase::Cancelling)
                {
                    job.release(Phase::Cancelling);
                    job.advance(nodes, Instant::now())?;
                    self.store.save(job)?;
                    if job.phase.is_terminal() {
                        ended = Some((
                            job.sync_id.clone(),
                            job.job_id.clone(),
                            match job.phase {
                                Phase::Completed => "Completed",
                                Phase::Failed => "Failed",
                                Phase::Cancelled => "Cancelled",
                                _ => "Unknown",
                            },
                        ));
                    }
                    self.changed = true;
                    self.active.retain(|j| !j.phase.is_terminal());
                }
                if let Some((sync_id, job_id, state)) = ended {
                    self.terminals.push(TerminalNotice {
                        sync_id,
                        job_id,
                        state,
                    });
                }
                id
            }
            _ => return Err("invalid scheduler command"),
        };
        if let Some(job) = self.active.iter().find(|job| job.job_id == *id) {
            return Ok(job.event(now_ms));
        }
        Ok(self
            .store
            .get(id)?
            .map_or_else(|| rejected(id, "job_not_found"), |job| job.event(now_ms)))
    }

    /// List stored jobs in insertion order, overlaying active scheduling state
    /// (such as an in-memory wait reason) on the persisted record.
    pub fn list(
        &self,
        limit: usize,
        offset: usize,
        now_ms: u64,
    ) -> Result<Vec<Value>, &'static str> {
        let stored = self.store.list(limit, offset)?;
        Ok(stored
            .into_iter()
            .map(|job| {
                self.active
                    .iter()
                    .find(|active| active.job_id == job.job_id)
                    .map_or_else(|| job.event(now_ms), |active| active.event(now_ms))
            })
            .collect())
    }

    /// Bounded task view for one Worker.
    ///
    /// `current` pages the live active allocations (usually tiny). `history`
    /// scans persisted jobs in insertion order and skips jobs that are still
    /// active; `all` includes both and overlays live state. The cursor for
    /// persisted scopes is the next store offset, and each request scans at
    /// most `NODE_SCAN_CAP` stored rows so a large local job store cannot turn
    /// one API call into an unbounded read.
    pub fn node_jobs(
        &self,
        worker: &str,
        scope: &str,
        cursor: usize,
        limit: usize,
        now_ms: u64,
    ) -> Result<Value, &'static str> {
        const PAGE: usize = 64;
        const NODE_SCAN_CAP: usize = 4_096;
        match scope {
            "current" => {
                let all: Vec<Value> = self
                    .active
                    .iter()
                    .filter(|job| {
                        job.assignments
                            .iter()
                            .any(|binding| binding.worker == worker)
                    })
                    .map(|job| job.event(now_ms))
                    .collect();
                let total = all.len();
                let items: Vec<Value> = all.into_iter().skip(cursor).take(limit).collect();
                let consumed = cursor.saturating_add(items.len());
                let has_more = consumed < total;
                Ok(json!({
                    "items": items,
                    "nextCursor": has_more.then(|| consumed.to_string()),
                    "hasMore": has_more,
                    "total": total,
                    "scope": "current",
                    "worker": worker,
                    "snapshotAtMs": now_ms,
                }))
            }
            "history" | "all" => {
                let history_only = scope == "history";
                let mut items = Vec::new();
                let mut offset = cursor;
                let mut scanned = 0usize;
                let mut exhausted = false;
                let mut next_cursor = None;
                'scan: while items.len() < limit && scanned < NODE_SCAN_CAP && !exhausted {
                    let page = self.store.list(PAGE, offset)?;
                    let count = page.len();
                    if count == 0 {
                        break;
                    }
                    for (index, stored) in page.iter().enumerate() {
                        scanned += 1;
                        let active = self.active.iter().find(|job| job.job_id == stored.job_id);
                        if history_only && active.is_some() {
                            continue;
                        }
                        let source = active.unwrap_or(stored);
                        let matches = source
                            .assignments
                            .iter()
                            .chain(source.previous.iter())
                            .any(|binding| binding.worker == worker);
                        if !matches {
                            continue;
                        }
                        items.push(source.event(now_ms));
                        if items.len() == limit {
                            if index + 1 < count || count == PAGE {
                                next_cursor = Some((offset + index + 1).to_string());
                            }
                            break 'scan;
                        }
                    }
                    offset += count;
                    if count < PAGE {
                        exhausted = true;
                    }
                }
                if items.len() < limit && !exhausted && next_cursor.is_none() {
                    next_cursor = Some(offset.to_string());
                }
                Ok(json!({
                    "items": items,
                    "nextCursor": next_cursor,
                    "hasMore": next_cursor.is_some(),
                    "scope": scope,
                    "worker": worker,
                    "snapshotAtMs": now_ms,
                    "scanned": scanned,
                }))
            }
            _ => Err("invalid_scope"),
        }
    }

    /// Page-number view for the Worker detail task history. Each request scans
    /// at most `NODE_SCAN_CAP` stored rows from the beginning; the bounded scan
    /// is reported as `scanLimited` when a page cannot be proven complete.
    pub fn node_jobs_page(
        &self,
        worker: &str,
        scope: &str,
        page: usize,
        limit: usize,
        now_ms: u64,
    ) -> Result<Value, &'static str> {
        const PAGE: usize = 64;
        const NODE_SCAN_CAP: usize = 4_096;
        if page == 0 || limit == 0 {
            return Err("invalid_page");
        }
        let skip = (page - 1).saturating_mul(limit);
        match scope {
            "current" => {
                let all: Vec<Value> = self
                    .active
                    .iter()
                    .filter(|job| {
                        job.assignments
                            .iter()
                            .any(|binding| binding.worker == worker)
                    })
                    .map(|job| job.event(now_ms))
                    .collect();
                let total = all.len();
                let items: Vec<Value> = all.into_iter().skip(skip).take(limit).collect();
                let has_more = skip.saturating_add(items.len()) < total;
                Ok(json!({
                    "items": items,
                    "page": page,
                    "pageSize": limit,
                    "hasMore": has_more,
                    "total": total,
                    "scope": "current",
                    "worker": worker,
                    "snapshotAtMs": now_ms,
                    "scanLimited": false,
                }))
            }
            "history" | "all" => {
                let history_only = scope == "history";
                let wanted = skip.saturating_add(limit).saturating_add(1);
                let mut matches = Vec::new();
                let mut scanned = 0usize;
                let mut offset = 0usize;
                let mut exhausted = false;
                while matches.len() < wanted && scanned < NODE_SCAN_CAP {
                    let rows = self.store.list(PAGE, offset)?;
                    if rows.is_empty() {
                        exhausted = true;
                        break;
                    }
                    let count = rows.len();
                    for stored in rows {
                        scanned += 1;
                        let active = self.active.iter().find(|job| job.job_id == stored.job_id);
                        if history_only && active.is_some() {
                            if scanned >= NODE_SCAN_CAP {
                                break;
                            }
                            continue;
                        }
                        let source = active.unwrap_or(&stored);
                        if source
                            .assignments
                            .iter()
                            .chain(source.previous.iter())
                            .any(|binding| binding.worker == worker)
                        {
                            matches.push(source.event(now_ms));
                        }
                        if matches.len() >= wanted || scanned >= NODE_SCAN_CAP {
                            break;
                        }
                    }
                    offset += count;
                    if count < PAGE {
                        exhausted = true;
                    }
                }
                let scan_limited = !exhausted && matches.len() < wanted;
                let has_more = matches.len() > skip.saturating_add(limit);
                let items: Vec<Value> = matches.into_iter().skip(skip).take(limit).collect();
                Ok(json!({
                    "items": items,
                    "page": page,
                    "pageSize": limit,
                    "hasMore": has_more,
                    "scope": scope,
                    "worker": worker,
                    "snapshotAtMs": now_ms,
                    "scanned": scanned,
                    "scanLimited": scan_limited,
                }))
            }
            _ => Err("invalid_scope"),
        }
    }

    pub fn find_run(&self, run_id: &str, now_ms: u64) -> Result<Option<Value>, &'static str> {
        if let Some(job) = self.active.iter().find(|job| job.run_id == run_id) {
            return Ok(Some(job.event(now_ms)));
        }
        Ok(self.store.by_run_id(run_id)?.map(|job| job.event(now_ms)))
    }

    /// Validate a submit request without inserting a job or changing any
    /// ledger. The temporary job is planned against a copy of current capacity.
    pub fn validate_submit(
        &self,
        request: &Submit,
        nodes: &Nodes,
        now_ms: u64,
    ) -> Result<Value, &'static str> {
        validate_submit_request(request)?;
        if let Some(job) = self.store.get(&request.id)? {
            if !job.matches_submit(request) {
                return Err("job_conflict");
            }
            return Ok(json!({
                "valid": true,
                "existing": true,
                "state": job.phase,
                "wouldStart": false,
            }));
        }
        let trial = Job {
            job_id: request.id.clone(),
            run_id: identifier()?,
            generation: 1,
            capability: request.capability.clone(),
            units: request.units,
            pool: request.pool.clone(),
            placement: request.placement.clone(),
            per_unit: request.per_unit,
            priority: request.priority,
            algorithm: request.algorithm.clone(),
            timeout_ms: request.timeout_ms,
            enqueued_at_ms: now_ms,
            cursor: None,
            plugin: request.plugin.clone(),
            sync_id: request.sync_id.clone(),
            result: None,
            error: None,
            phase: Phase::Pending,
            assignments: vec![],
            previous: vec![],
            rejected: vec![],
            deadline: None,
            wait: None,
        };
        let mut free: BTreeMap<String, UnitResources> = nodes
            .iter()
            .map(|(id, node)| (id.clone(), node.resources.capacity()))
            .collect();
        for job in &self.active {
            for binding in &job.assignments {
                if nodes
                    .get(&binding.worker)
                    .is_some_and(|node| node.session == binding.session)
                    && let Some(balance) = free.get_mut(&binding.worker)
                {
                    *balance = balance
                        .checked_sub(&job.per_unit)
                        .ok_or("resource accounting error")?;
                }
            }
        }
        // Record balances before planning. A named, disconnected Worker
        // must remain visible even when another node can be used instead.
        let mut candidates = Vec::new();
        for id in nodes.keys().chain(
            trial
                .placement
                .worker_ids
                .iter()
                .filter(|id| !nodes.contains_key(*id)),
        ) {
            let reason = match nodes.get(id) {
                None => Some("offline"),
                Some(node) if node.resources.pool != trial.pool => Some("pool_unavailable"),
                Some(_)
                    if trial.placement.mode == PlacementMode::Required
                        && !trial.placement.worker_ids.contains(id) =>
                {
                    Some("outside_selection")
                }
                Some(node) if !node.resources.capabilities.contains(&trial.capability) => {
                    Some("capability_unavailable")
                }
                Some(node) if !trial.labels_match(node) => Some("labels_unavailable"),
                Some(node) if !trial.hard_match(node) => Some("plugin_unavailable"),
                Some(node) if node.draining => Some("draining"),
                Some(_) if !trial.per_unit.fits(&free[id]) => Some("insufficient_resources"),
                Some(_)
                    if trial.capability == EXCHANGE && !trial.has_peer(id, nodes, &free, &[]) =>
                {
                    Some("exchange_peer_unavailable")
                }
                Some(_) => None,
            };
            candidates.push(json!({"worker":id,"free":free.get(id),"reason":reason}));
        }
        let mut trial = trial;
        trial.plan(nodes, &mut free, Instant::now())?;
        let full = self.active.len() >= self.limit;
        let assignments: Vec<_> = trial.assignments.iter().filter(|_| !full)
            .map(|binding| json!({"unit":binding.unit, "worker":binding.worker,"fallback":binding.fallback}))
            .collect();
        let wait = trial.wait.as_ref();
        Ok(json!({
            "valid": true,
            "existing": false,
            "snapshotAtMs": now_ms,
            "candidates": candidates,
            "wouldStart": assignments.len() == trial.units as usize,
            "waitReason": if full {Some("queue_full")} else {wait.map(|wait| wait.reason)},
            "blocked": wait.and_then(|wait| wait.blocked.clone()),
            "assignments": assignments,
        }))
    }
}

fn validate_submit_request(request: &Submit) -> Result<(), &'static str> {
    if !request.algorithm.valid() {
        return Err("unsupported_algorithm");
    }
    if !super::valid_plugin_timeout(request.timeout_ms) {
        return Err("invalid_timeout");
    }
    if !(1..=MAX_UNITS).contains(&request.units)
        || (request.capability == EXCHANGE && request.units != 2)
        || (request.capability == PLUGIN && (request.units != 1 || request.plugin.is_none()))
        || (request.capability != PLUGIN && request.plugin.is_some())
        || request
            .sync_id
            .as_deref()
            .is_some_and(|id| !valid_id(id) || request.plugin.is_none())
        || !valid_id(&request.capability)
        || !valid_id(&request.pool)
        || !request.placement.valid()
        || !request.per_unit.valid()
    {
        return Err("invalid_job");
    }
    // Snapshot plans live in the selected Worker's local staging store.
    // Reassigning to another Worker could silently recompute shard cuts.
    if let Some(run) = &request.plugin {
        let required = match run.operation.as_str() {
            "snapshot" => Some("snapshot_worker_required"),
            "apply" | "inspect" => Some("sink_worker_required"),
            _ => None,
        };
        if let Some(code) = required
            && request.sync_id.is_none()
            && (request.placement.mode != PlacementMode::Required
                || request.placement.worker_ids.len() != 1)
        {
            return Err(code);
        }
    }
    if let Some(run) = &request.plugin
        && (!run.plugin.valid()
            || run.operation.is_empty()
            || serde_json::to_vec(run)
                .map_or(true, |bytes| bytes.len() > crate::plugin::MAX_RUN_BYTES))
    {
        return Err("invalid_job");
    }
    Ok(())
}

fn rejected(id: &str, reason: &str) -> Value {
    json!({"event":"rejected","job_id":id,"reason":reason})
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::console::Submit;
    use crate::dispatch::Resources;
    use crate::plugin::PluginArtifact;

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
                        draining: false,
                        resources: Resources {
                            exchange_peers: vec![],
                            slots: *slots,
                            capabilities: capabilities.iter().map(|c| (*c).to_owned()).collect(),
                            plugins: Default::default(),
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
            priority: Priority::Normal,
            algorithm: AlgorithmRef::default(),
            timeout_ms: crate::dispatch::DEFAULT_PLUGIN_TIMEOUT_MS,
            plugin: None,
            sync_id: None,
        }
    }

    #[test]
    fn worker_checks_shared_assignment_before_native_call() {
        let backend = crate::storage::test_support::memory_backend();
        let mut scheduler = Scheduler::open_shared(backend.clone(), 8).unwrap();
        let mut nodes = nodes(&[("a", 2, 4000, 4096, "default", &["plugin"], &[])]);
        let artifact = PluginArtifact {
            id: "org.example.source".into(),
            version: "1.0.0".into(),
            digest: "a".repeat(64),
        };
        std::sync::Arc::make_mut(&mut nodes.get_mut("a").unwrap().resources.plugins)
            .push(artifact.clone());
        let mut request = submit("discover", 1, "plugin");
        request.plugin = Some(PluginRun {
            plugin: artifact,
            operation: "discover".into(),
            config: json!({}),
            input: json!({}),
        });
        scheduler
            .handle(&Command::Submit(request.clone()), &nodes)
            .unwrap();
        let allocation = scheduler.poll(&nodes, "a", "session-a", &[]).unwrap()[0]
            .allocation
            .clone();
        let receipt = |outcome| Receipt {
            allocation: allocation.clone(),
            outcome,
        };
        let start = scheduler
            .poll(&nodes, "a", "session-a", &[receipt(Outcome::Reserved)])
            .unwrap();
        let Action::StartPlugin {
            job_id,
            sync_id,
            run,
            timeout_ms,
        } = start[0].action.clone()
        else {
            panic!("missing plugin start")
        };
        let fence = crate::dispatch::PluginFence {
            worker: "a".into(),
            session: "session-a".into(),
            allocation: allocation.clone(),
            job_id,
            sync_id,
            run,
            timeout_ms,
            deadline: tokio::sync::watch::channel(Instant::now() + LEASE).1,
        };
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let form = crate::plugin::PluginForm { fields: vec![] };
        let check = |f: &crate::dispatch::PluginFence| {
            rt.block_on(f.verify(Some(&backend), request.per_unit, &form))
        };
        check(&fence).unwrap();
        scheduler
            .poll(&nodes, "a", "session-a", &[receipt(Outcome::Running)])
            .unwrap();
        check(&fence).unwrap();
        for i in 0..8 {
            let mut old = fence.clone();
            match i {
                0 => old.worker = "other".into(),
                1 => old.session = "old".into(),
                2 => old.allocation.generation += 1,
                3 => old.allocation.unit += 1,
                4 => old.allocation.run_id = "other".into(),
                5 => old.run.config = json!({"other":true}),
                6 => old.timeout_ms += 1,
                _ => old.job_id = "missing".into(),
            }
            assert_eq!(check(&old).unwrap_err().code, "stale_assignment");
        }
        let mut quota = request.per_unit;
        quota.memory_mib += 1;
        assert_eq!(
            rt.block_on(fence.verify(Some(&backend), quota, &form))
                .unwrap_err()
                .code,
            "stale_assignment"
        );
        let mut managed = fence.clone();
        managed.sync_id = Some("orders".into());
        assert_eq!(
            rt.block_on(managed.verify(None, quota, &form))
                .unwrap_err()
                .code,
            "shared_storage_required"
        );
        // Reopening the Coordinator fences the old session before any new start.
        let _reopened = Scheduler::open_shared(backend.clone(), 8).unwrap();
        assert_eq!(check(&fence).unwrap_err().code, "stale_assignment");
    }

    #[test]
    fn shared_restart_pages_default_queue_and_detects_one_extra_job() {
        let backend = crate::storage::test_support::memory_backend();
        let mut scheduler = Scheduler::open_shared(backend.clone(), 1024).unwrap();
        scheduler
            .handle(&Command::Submit(submit("first", 1, "probe")), &Nodes::new())
            .unwrap();
        let jobs: Vec<_> = (1..=1000)
            .map(|index| {
                let mut job = scheduler.active[0].clone();
                job.job_id = format!("job-{index}");
                job.run_id = format!("run-{index}");
                job
            })
            .collect();
        for page in jobs.chunks(100) {
            scheduler.store.save_many(page).unwrap();
        }
        let restored = Scheduler::open_shared(backend.clone(), 1024).unwrap();
        assert_eq!(restored.active.len(), 1001);
        assert_eq!(restored.active[0].job_id, "first");
        assert_eq!(restored.active[1000].job_id, "job-1000");
        assert!(matches!(
            Scheduler::open_shared(backend, 1000),
            Err("invalid active job or capacity below stored jobs")
        ));
    }

    fn submit_reason(nodes: &Nodes, configure: impl FnOnce(&mut Submit)) -> Value {
        let tmp = tempfile::tempdir().unwrap();
        let mut scheduler = Scheduler::open(&tmp.path().join("jobs.db"), 16).unwrap();
        let mut request = submit("job", 1, "probe");
        configure(&mut request);
        scheduler.handle(&Command::Submit(request), nodes).unwrap()
    }

    /// Cancel a one-Worker job and deliver its release receipts immediately.
    fn release(scheduler: &mut Scheduler, nodes: &Nodes, id: &str) {
        let job = scheduler
            .active
            .iter()
            .find(|job| job.job_id == id)
            .unwrap()
            .clone();
        let first = job.assignments.first().unwrap();
        assert!(
            job.assignments
                .iter()
                .all(|binding| binding.worker == first.worker && binding.session == first.session)
        );
        let receipts: Vec<_> = job
            .assignments
            .iter()
            .map(|binding| Receipt {
                allocation: Allocation {
                    run_id: job.run_id.clone(),
                    generation: job.generation,
                    unit: binding.unit,
                },
                outcome: Outcome::Released,
            })
            .collect();
        scheduler
            .handle(&Command::Cancel(id.into()), nodes)
            .unwrap();
        scheduler
            .tick(nodes, Some((&first.worker, &first.session, &receipts)))
            .unwrap();
    }

    fn assigned(scheduler: &Scheduler, id: &str) -> Option<String> {
        scheduler
            .active
            .iter()
            .find(|job| job.job_id == id)
            .and_then(|job| job.assignments.first())
            .map(|binding| binding.worker.clone())
    }

    #[test]
    fn poll_prioritizes_cancel_over_reservation_and_observation() {
        let tmp = tempfile::tempdir().unwrap();
        let mut scheduler = Scheduler::open(&tmp.path().join("jobs.db"), 4).unwrap();
        let mut nodes = nodes(&[
            ("a", 3, 3000, 3072, "default", &[EXCHANGE, "probe"], &[]),
            ("b", 1, 1000, 1024, "default", &[EXCHANGE], &[]),
        ]);
        nodes.get_mut("a").unwrap().resources.exchange_peers = vec!["b".into()];
        nodes.get_mut("b").unwrap().resources.exchange_peers = vec!["a".into()];
        scheduler
            .handle(&Command::Submit(submit("flow", 2, EXCHANGE)), &nodes)
            .unwrap();
        let flow = &mut scheduler.active[0];
        assert_eq!(flow.assignments.len(), 2);
        flow.phase = Phase::Running;
        flow.deadline = None;
        for binding in &mut flow.assignments {
            binding.stage = Stage::Running;
        }
        for name in ["reserve", "cancel"] {
            scheduler
                .handle(&Command::Submit(submit(name, 1, "probe")), &nodes)
                .unwrap();
        }
        scheduler
            .handle(&Command::Cancel("cancel".into()), &nodes)
            .unwrap();
        let orders = scheduler.poll(&nodes, "a", "session-a", &[]).unwrap();
        assert_eq!(orders.len(), 3);
        assert!(matches!(orders[0].action, Action::Cancel));
        assert!(matches!(orders[1].action, Action::Reserve { .. }));
        assert!(matches!(orders[2].action, Action::Inspect));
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

        // Fill A first with a job that may use any Worker in the pool and
        // explicitly packs both units onto one Worker.
        let mut filler_request = submit("filled", 2, "probe");
        filler_request.algorithm = AlgorithmRef {
            id: "pack".into(),
            version: "1".into(),
        };
        let filled = scheduler
            .handle(&Command::Submit(filler_request), &nodes)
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
    fn priority_orders_queue_and_waiting_promotion_beats_a_new_normal_job() {
        let tmp = tempfile::tempdir().unwrap();
        let mut scheduler = Scheduler::open(&tmp.path().join("jobs.db"), 16).unwrap();
        let nodes = nodes(&[("a", 1, 2000, 2048, "default", &["probe"], &[])]);
        scheduler
            .handle(&Command::Submit(submit("blocker", 1, "probe")), &nodes)
            .unwrap();
        let mut low = submit("low", 1, "probe");
        low.priority = Priority::Low;
        let normal = submit("normal", 1, "probe");
        let mut high = submit("high", 1, "probe");
        high.priority = Priority::High;
        let mut critical = submit("critical", 1, "probe");
        critical.priority = Priority::Critical;
        for request in [low, normal, high, critical] {
            scheduler.handle(&Command::Submit(request), &nodes).unwrap();
        }
        for id in ["low", "normal", "high", "critical"] {
            assert_eq!(assigned(&scheduler, id), None);
        }

        // FIFO is not the order: critical was submitted last but runs first.
        release(&mut scheduler, &nodes, "blocker");
        assert_eq!(assigned(&scheduler, "critical").as_deref(), Some("a"));
        for id in ["low", "normal", "high"] {
            assert_eq!(assigned(&scheduler, id), None);
        }
        release(&mut scheduler, &nodes, "critical");
        assert_eq!(assigned(&scheduler, "high").as_deref(), Some("a"));
        release(&mut scheduler, &nodes, "high");
        assert_eq!(assigned(&scheduler, "normal").as_deref(), Some("a"));
        release(&mut scheduler, &nodes, "normal");
        assert_eq!(assigned(&scheduler, "low").as_deref(), Some("a"));
        release(&mut scheduler, &nodes, "low");

        // A low-priority job with a persisted hour of waiting is effectively
        // high and is placed before a freshly submitted normal job.
        scheduler
            .handle(&Command::Submit(submit("blocker2", 1, "probe")), &nodes)
            .unwrap();
        let mut aged = submit("aged", 1, "probe");
        aged.priority = Priority::Low;
        scheduler.handle(&Command::Submit(aged), &nodes).unwrap();
        let index = scheduler
            .active
            .iter()
            .position(|job| job.job_id == "aged")
            .unwrap();
        let enqueued = unix_ms() - 3_600_000 - 5_000;
        scheduler.active[index].enqueued_at_ms = enqueued;
        scheduler
            .handle(&Command::Submit(submit("fresh", 1, "probe")), &nodes)
            .unwrap();
        let aged_status = scheduler
            .handle(&Command::Status("aged".into()), &nodes)
            .unwrap();
        assert_eq!(aged_status["priority"], "low");
        assert_eq!(aged_status["effectivePriority"], "high");
        assert_eq!(aged_status["enqueuedAtMs"], enqueued);
        assert!(aged_status["waitedMs"].as_u64().unwrap() >= 3_600_000);
        release(&mut scheduler, &nodes, "blocker2");
        assert_eq!(assigned(&scheduler, "aged").as_deref(), Some("a"));
        assert_eq!(assigned(&scheduler, "fresh"), None);
        release(&mut scheduler, &nodes, "aged");
        assert_eq!(assigned(&scheduler, "fresh").as_deref(), Some("a"));
    }

    #[test]
    fn same_priority_uses_enqueue_time_then_run_id() {
        let tmp = tempfile::tempdir().unwrap();
        let mut scheduler = Scheduler::open(&tmp.path().join("jobs.db"), 16).unwrap();
        let nodes = nodes(&[("a", 1, 2000, 2048, "default", &["probe"], &[])]);
        scheduler
            .handle(&Command::Submit(submit("blocker", 1, "probe")), &nodes)
            .unwrap();
        scheduler
            .handle(&Command::Submit(submit("later", 1, "probe")), &nodes)
            .unwrap();
        scheduler
            .handle(&Command::Submit(submit("earlier", 1, "probe")), &nodes)
            .unwrap();
        let now = unix_ms();
        for (id, enqueued) in [("later", now - 1000), ("earlier", now - 2000)] {
            let index = scheduler
                .active
                .iter()
                .position(|job| job.job_id == id)
                .unwrap();
            scheduler.active[index].enqueued_at_ms = enqueued;
        }
        release(&mut scheduler, &nodes, "blocker");
        assert_eq!(assigned(&scheduler, "earlier").as_deref(), Some("a"));
        assert_eq!(assigned(&scheduler, "later"), None);
        release(&mut scheduler, &nodes, "earlier");
        assert_eq!(assigned(&scheduler, "later").as_deref(), Some("a"));
        release(&mut scheduler, &nodes, "later");

        // Equal enqueue timestamps fall back to the smaller run ID even when
        // that job was submitted second.
        scheduler
            .handle(&Command::Submit(submit("blocker2", 1, "probe")), &nodes)
            .unwrap();
        scheduler
            .handle(&Command::Submit(submit("tie-z", 1, "probe")), &nodes)
            .unwrap();
        scheduler
            .handle(&Command::Submit(submit("tie-a", 1, "probe")), &nodes)
            .unwrap();
        let now = unix_ms();
        for (id, run_id) in [("tie-z", "f".repeat(32)), ("tie-a", "0".repeat(32))] {
            let index = scheduler
                .active
                .iter()
                .position(|job| job.job_id == id)
                .unwrap();
            scheduler.active[index].enqueued_at_ms = now;
            scheduler.active[index].run_id = run_id;
        }
        release(&mut scheduler, &nodes, "blocker2");
        assert_eq!(assigned(&scheduler, "tie-a").as_deref(), Some("a"));
        assert_eq!(assigned(&scheduler, "tie-z"), None);
    }

    #[test]
    fn round_robin_cursor_survives_a_recovery_generation() {
        let tmp = tempfile::tempdir().unwrap();
        let mut scheduler = Scheduler::open(&tmp.path().join("jobs.db"), 16).unwrap();
        let nodes = nodes(&[
            ("a", 2, 4000, 4096, "default", &["probe"], &[]),
            ("b", 2, 4000, 4096, "default", &["probe"], &[]),
        ]);
        let mut request = submit("rr", 1, "probe");
        request.algorithm = AlgorithmRef {
            id: "round_robin".into(),
            version: "1".into(),
        };
        let value = scheduler.handle(&Command::Submit(request), &nodes).unwrap();
        assert_eq!(value["assignments"][0]["worker"], "a");
        assert_eq!(value["cursor"], "a");
        assert_eq!(value["algorithm"]["id"], "round_robin");
        assert_eq!(value["algorithm"]["version"], "1");

        // Force the reservation to time out, then let Worker a release it.
        scheduler.active[0].deadline = Some(Instant::now());
        scheduler.tick(&nodes, None).unwrap();
        assert_eq!(scheduler.active[0].phase, Phase::Recovering);
        let job = scheduler.active[0].clone();
        let receipt = Receipt {
            allocation: Allocation {
                run_id: job.run_id.clone(),
                generation: job.generation,
                unit: 0,
            },
            outcome: Outcome::Released,
        };
        let released = scheduler
            .poll(&nodes, "a", "session-a", &[receipt])
            .unwrap();
        assert!(released.is_empty(), "the retry belongs to the next Worker");
        let retry = scheduler.poll(&nodes, "b", "session-b", &[]).unwrap();
        assert_eq!(retry.len(), 1);
        assert_eq!(retry[0].allocation.generation, 2);
        assert!(matches!(retry[0].action, Action::Reserve { .. }));
        let recovered = scheduler
            .handle(&Command::Status("rr".into()), &nodes)
            .unwrap();
        assert_eq!(recovered["generation"], 2);
        assert_eq!(recovered["assignments"][0]["worker"], "b");
        assert_eq!(recovered["cursor"], "b");

        for (id, version) in [("legacy", "1"), ("spread", "0")] {
            let mut bad = submit("bad", 1, "probe");
            bad.algorithm = AlgorithmRef {
                id: id.into(),
                version: version.into(),
            };
            assert_eq!(
                scheduler.handle(&Command::Submit(bad), &nodes).unwrap()["reason"],
                "unsupported_algorithm"
            );
        }
    }

    #[test]
    fn spread_counts_units_planned_in_the_same_round() {
        let tmp = tempfile::tempdir().unwrap();
        let mut scheduler = Scheduler::open(&tmp.path().join("jobs.db"), 8).unwrap();
        let nodes = nodes(&[
            ("a", 4, 4000, 4096, "default", &["probe"], &[]),
            ("b", 5, 5000, 5120, "default", &["probe"], &[]),
        ]);
        let mut request = submit("spread", 4, "probe");
        request.algorithm = AlgorithmRef {
            id: "spread".into(),
            version: "1".into(),
        };
        let value = scheduler.handle(&Command::Submit(request), &nodes).unwrap();
        let assignments = value["assignments"].as_array().unwrap();
        assert_eq!(assignments.len(), 4);
        assert_eq!(
            assignments
                .iter()
                .filter(|assignment| assignment["worker"] == "a")
                .count(),
            2,
            "spread must count units added earlier in the same planning round"
        );
        assert_eq!(
            assignments
                .iter()
                .filter(|assignment| assignment["worker"] == "b")
                .count(),
            2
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

    #[test]
    fn plugin_pin_is_a_hard_constraint_and_diagnostics_name_missing_artifact() {
        let tmp = tempfile::tempdir().unwrap();
        let mut scheduler = Scheduler::open(&tmp.path().join("jobs.db"), 8).unwrap();
        let artifact = PluginArtifact {
            id: "org.flowra.example.normalize".into(),
            version: "0.1.0".into(),
            digest: "a".repeat(64),
        };
        let run = PluginRun {
            plugin: artifact.clone(),
            operation: "transform".into(),
            config: json!({"column": "name", "output": "clean"}),
            input: json!({"records": [{"name": "Ada"}]}),
        };
        let mut request = submit("pinned", 1, "plugin");
        request.plugin = Some(run);
        let mut nodes = nodes(&[
            ("a", 2, 4000, 4096, "default", &["probe", "plugin"], &[]),
            ("b", 2, 4000, 4096, "default", &["probe", "plugin"], &[]),
        ]);
        let waiting = scheduler
            .handle(&Command::Submit(request.clone()), &nodes)
            .unwrap();
        assert_eq!(waiting["state"], "Pending");
        assert_eq!(waiting["reason"], "plugin_unavailable");
        assert_eq!(waiting["assignments"], json!([]));

        std::sync::Arc::make_mut(&mut nodes.get_mut("b").unwrap().resources.plugins)
            .push(artifact.clone());
        let event = scheduler
            .handle(&Command::Status("pinned".into()), &nodes)
            .unwrap();
        let assignments = event["assignments"].as_array().unwrap();
        assert_eq!(assignments.len(), 1);
        assert_eq!(assignments[0]["worker"], "b");
        assert_eq!(event["plugin"], json!(artifact));
        // Replaying the same job id with a different request is a conflict.
        let mut changed = request;
        changed.plugin.as_mut().unwrap().input = json!({"records": [{"name": "Grace"}]});
        assert_eq!(
            scheduler.handle(&Command::Submit(changed), &nodes).unwrap()["reason"],
            "job_conflict"
        );
    }

    #[test]
    fn pending_pinned_job_fails_explicitly_when_catalog_confirms_artifact_loss() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("jobs.db");
        let mut scheduler = Scheduler::open(&path, 8).unwrap();
        let artifact = PluginArtifact {
            id: "org.flowra.example.normalize".into(),
            version: "0.1.0".into(),
            digest: "a".repeat(64),
        };
        let run = PluginRun {
            plugin: artifact.clone(),
            operation: "transform".into(),
            config: json!({"column": "name", "output": "clean"}),
            input: json!({"records": [{"name": "Ada"}]}),
        };
        let mut request = submit("lost-pin", 1, "plugin");
        request.plugin = Some(run.clone());
        let nodes = nodes(&[("a", 2, 4000, 4096, "default", &["plugin"], &[])]);
        let waiting = scheduler.handle(&Command::Submit(request), &nodes).unwrap();
        assert_eq!(waiting["state"], "Pending");
        assert_eq!(waiting["reason"], "plugin_unavailable");

        // A transient shared-store failure must not terminate queued work.
        scheduler
            .fail_missing_pinned(|_| Err(PluginError::new("artifact_store_corrupt")))
            .unwrap();
        assert_eq!(scheduler.active[0].phase, Phase::Pending);
        assert!(scheduler.active[0].error.is_none());

        scheduler
            .fail_missing_pinned(|seen| {
                assert_eq!(seen, &artifact);
                Err(PluginError::new("missing_artifact"))
            })
            .unwrap();
        let failed = &scheduler.active[0];
        assert_eq!(failed.phase, Phase::Failed);
        assert_eq!(
            failed.error.as_ref().expect("failure code").code,
            "missing_artifact"
        );
        assert!(failed.result.is_none());
        assert_eq!(failed.plugin.as_ref(), Some(&run));
        let run_id = failed.run_id.clone();

        // The terminal failure persists instead of being silently requeued.
        drop(scheduler);
        let reopened = Scheduler::open(&path, 8).unwrap();
        assert!(reopened.active.is_empty());
        let stored = reopened.find_run(&run_id, 1).unwrap().unwrap();
        assert_eq!(stored["state"], "Failed");
        assert_eq!(stored["error"]["code"], "missing_artifact");
        assert_eq!(stored["plugin"]["digest"], artifact.digest);
    }

    #[test]
    fn plugin_timeout_is_fixed_in_the_job_and_start_plugin_order() {
        let tmp = tempfile::tempdir().unwrap();
        let mut scheduler = Scheduler::open(&tmp.path().join("jobs.db"), 8).unwrap();
        let artifact = PluginArtifact {
            id: "org.flowra.example.normalize".into(),
            version: "0.1.0".into(),
            digest: "a".repeat(64),
        };
        let run = PluginRun {
            plugin: artifact.clone(),
            operation: "transform".into(),
            config: json!({"column": "name", "output": "clean"}),
            input: json!({"records": [{"name": "Ada"}]}),
        };
        let mut nodes = nodes(&[("a", 2, 4000, 4096, "default", &["plugin"], &[])]);
        std::sync::Arc::make_mut(&mut nodes.get_mut("a").unwrap().resources.plugins).push(artifact);
        let mut request = submit("slow-plugin", 1, "plugin");
        request.plugin = Some(run);
        request.timeout_ms = 120_000;
        let event = scheduler
            .handle(&Command::Submit(request.clone()), &nodes)
            .unwrap();
        assert_eq!(event["timeoutMs"], 120_000);
        let reserve = scheduler.poll(&nodes, "a", "session-a", &[]).unwrap();
        let receipts: Vec<_> = reserve
            .iter()
            .map(|order| Receipt {
                allocation: order.allocation.clone(),
                outcome: Outcome::Reserved,
            })
            .collect();
        assert!(
            receipts
                .iter()
                .all(|receipt| receipt.outcome == Outcome::Reserved)
        );
        let start = scheduler.poll(&nodes, "a", "session-a", &receipts).unwrap();
        let timeout = start
            .iter()
            .find_map(|order| match &order.action {
                Action::StartPlugin { timeout_ms, .. } => Some(*timeout_ms),
                _ => None,
            })
            .expect("StartPlugin order");
        assert_eq!(timeout, 120_000);

        // The timeout is part of the pinned request: a replay with a different
        // limit is a conflict rather than a silent change to a stored job.
        let mut changed = request.clone();
        changed.timeout_ms = crate::dispatch::DEFAULT_PLUGIN_TIMEOUT_MS;
        assert_eq!(
            scheduler.handle(&Command::Submit(changed), &nodes).unwrap()["reason"],
            "job_conflict"
        );

        for invalid in [0, 999, crate::dispatch::MAX_PLUGIN_TIMEOUT_MS + 1] {
            let mut bad = submit("bad-timeout", 1, "probe");
            bad.timeout_ms = invalid;
            assert_eq!(
                scheduler.handle(&Command::Submit(bad), &nodes).unwrap()["reason"],
                "invalid_timeout"
            );
        }
    }

    #[test]
    fn draining_node_finishes_existing_work_but_gets_no_new_placement() {
        let tmp = tempfile::tempdir().unwrap();
        let mut scheduler = Scheduler::open(&tmp.path().join("jobs.db"), 16).unwrap();
        let mut nodes = nodes(&[
            ("a", 2, 4000, 4096, "default", &["probe"], &[]),
            ("b", 2, 4000, 4096, "default", &["probe"], &[]),
        ]);
        let mut pinned = submit("on-a", 1, "probe");
        pinned.placement = Placement {
            mode: PlacementMode::Required,
            worker_ids: vec!["a".into()],
            labels: BTreeMap::new(),
        };
        let started = scheduler.handle(&Command::Submit(pinned), &nodes).unwrap();
        assert_eq!(started["state"], "Reserving");
        let allocation = scheduler
            .poll(&nodes, "a", "session-a", &[])
            .unwrap()
            .into_iter()
            .next()
            .expect("reserve order")
            .allocation;
        let receipt = |outcome| Receipt {
            allocation: allocation.clone(),
            outcome,
        };
        scheduler
            .poll(&nodes, "a", "session-a", &[receipt(Outcome::Reserved)])
            .unwrap();
        scheduler
            .poll(&nodes, "a", "session-a", &[receipt(Outcome::Running)])
            .unwrap();
        let running = scheduler
            .handle(&Command::Status("on-a".into()), &nodes)
            .unwrap();
        assert_eq!(running["state"], "Running");

        // Operator drains worker a while its allocation is still running.
        nodes.get_mut("a").unwrap().draining = true;
        let after = scheduler
            .handle(&Command::Status("on-a".into()), &nodes)
            .unwrap();
        assert_eq!(
            after["state"], "Running",
            "draining must not fence or migrate a running allocation"
        );
        let completed = scheduler
            .poll(
                &nodes,
                "a",
                "session-a",
                &[receipt(Outcome::Completed {
                    result: json!({"ok": true}),
                })],
            )
            .unwrap();
        assert!(completed.is_empty());
        assert_eq!(
            scheduler
                .handle(&Command::Status("on-a".into()), &nodes)
                .unwrap()["state"],
            "Completed"
        );

        // A strict pin to the draining node waits explicitly; no order is sent.
        let mut waiting = submit("wait-for-a", 1, "probe");
        waiting.placement = Placement {
            mode: PlacementMode::Required,
            worker_ids: vec!["a".into()],
            labels: BTreeMap::new(),
        };
        let pending = scheduler
            .handle(&Command::Submit(waiting.clone()), &nodes)
            .unwrap();
        assert_eq!(pending["state"], "Pending");
        assert_eq!(pending["reason"], "node_draining", "{pending}");
        assert_eq!(pending["assignments"], json!([]));
        assert!(
            scheduler
                .poll(&nodes, "a", "session-a", &[])
                .unwrap()
                .is_empty()
        );
        let mut preview_request = waiting.clone();
        preview_request.id = "wait-for-a-preview".into();
        let preview = scheduler
            .validate_submit(&preview_request, &nodes, unix_ms())
            .unwrap();
        assert_eq!(preview["waitReason"], "node_draining");
        assert_eq!(preview["wouldStart"], false);
        assert!(
            preview["candidates"]
                .as_array()
                .unwrap()
                .iter()
                .any(|item| item["worker"] == "a" && item["reason"] == "draining")
        );

        // Auto placement is routed to the remaining healthy node.
        let moved = scheduler
            .handle(&Command::Submit(submit("elsewhere", 1, "probe")), &nodes)
            .unwrap();
        assert_eq!(moved["state"], "Reserving");
        assert_eq!(moved["assignments"][0]["worker"], "b");

        // Resume clears only the drain constraint: the pinned job is placed on
        // its required node again by the original placement rule.
        nodes.get_mut("a").unwrap().draining = false;
        let resumed = scheduler
            .handle(&Command::Status("wait-for-a".into()), &nodes)
            .unwrap();
        assert_eq!(resumed["state"], "Reserving");
        let assignments = resumed["assignments"].as_array().unwrap();
        assert_eq!(assignments.len(), 1);
        assert_eq!(assignments[0]["worker"], "a");
    }

    #[test]
    fn preferred_drain_falls_back_with_explicit_reason() {
        let tmp = tempfile::tempdir().unwrap();
        let mut scheduler = Scheduler::open(&tmp.path().join("jobs.db"), 8).unwrap();
        let mut nodes = nodes(&[
            ("a", 2, 4000, 4096, "default", &["probe"], &[]),
            ("b", 2, 4000, 4096, "default", &["probe"], &[]),
        ]);
        nodes.get_mut("a").unwrap().draining = true;
        let mut preferred = submit("preferred", 1, "probe");
        preferred.placement = Placement {
            mode: PlacementMode::Preferred,
            worker_ids: vec!["a".into()],
            labels: BTreeMap::new(),
        };
        let event = scheduler
            .handle(&Command::Submit(preferred), &nodes)
            .unwrap();
        assert_eq!(event["state"], "Reserving");
        assert_eq!(event["assignments"][0]["worker"], "b");
        assert_eq!(event["assignments"][0]["fallback"], "preferred_unavailable");
    }
}
