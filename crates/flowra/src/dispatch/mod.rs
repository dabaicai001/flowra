mod algorithm;
mod executor;
mod fence;
mod scheduler;
mod store;

use crate::plugin::{PluginArtifact, PluginError, PluginRun};
pub use algorithm::{AlgorithmRef, Candidate, Priority};
pub(crate) use executor::Executor;
pub(crate) use fence::{PluginFence, SyncFence, lease_expired};
pub(crate) use scheduler::Scheduler;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

/// A worst-case catalog (128 byte id, 64 byte SemVer, 64 hex digest)
/// plus resource labels and peer metadata fits a single 128 KiB Register.
pub const MAX_WORKER_PLUGINS: usize = 256;
pub const MAX_UNITS: u8 = 8;
/// Capability/order-format versions retained for stored job records, tests and
/// documentation. The control wire protocol is `control::wire::VERSION` (v10),
/// independent from these capability-derived values.
#[allow(dead_code)]
pub const PROTOCOL: u16 = 3;
#[allow(dead_code)]
pub const EXCHANGE_PROTOCOL: u16 = 4;
#[allow(dead_code)]
pub const PLUGIN_PROTOCOL: u16 = 8;
pub const EXCHANGE: &str = "exchange";
pub const PLUGIN: &str = crate::plugin::PLUGIN_CAPABILITY;
pub const DEFAULT_POOL: &str = "default";
pub const MAX_CPU_MILLIS: u32 = 1_000_000;
pub const MAX_MEMORY_MIB: u64 = 1_048_576;
/// Default execution limit for one plugin call (one allocation) in milliseconds.
pub const DEFAULT_PLUGIN_TIMEOUT_MS: u64 = 60_000;
pub const MIN_PLUGIN_TIMEOUT_MS: u64 = 1_000;
pub const MAX_PLUGIN_TIMEOUT_MS: u64 = 86_400_000;
const MAX_LABELS: usize = 8;
const MAX_WORKERS: usize = 64;

pub(crate) fn valid_plugin_timeout(timeout_ms: u64) -> bool {
    (MIN_PLUGIN_TIMEOUT_MS..=MAX_PLUGIN_TIMEOUT_MS).contains(&timeout_ms)
}

fn default_plugin_timeout_ms() -> u64 {
    DEFAULT_PLUGIN_TIMEOUT_MS
}

fn plugin_timeout_is_default(timeout_ms: &u64) -> bool {
    *timeout_ms == DEFAULT_PLUGIN_TIMEOUT_MS
}

/// Declared capacity of one Worker. `cpu_millis` is in millicores and
/// `memory_mib` is in MiB. Both are reservation amounts for quota accounting.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Resources {
    pub slots: u8,
    pub capabilities: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exchange_peers: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub plugins: std::sync::Arc<Vec<PluginArtifact>>,
    #[serde(default = "default_pool")]
    pub pool: String,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    #[serde(rename = "cpuMillis")]
    pub cpu_millis: u32,
    #[serde(rename = "memoryMiB")]
    pub memory_mib: u64,
}

fn default_pool() -> String {
    DEFAULT_POOL.to_owned()
}

fn valid_labels(labels: &BTreeMap<String, String>) -> bool {
    labels.len() <= MAX_LABELS
        && labels
            .iter()
            .all(|(key, value)| crate::config::valid_id(key) && crate::config::valid_id(value))
}

impl Resources {
    #[allow(dead_code)]
    pub fn protocol(&self) -> u16 {
        if !self.plugins.is_empty() {
            PLUGIN_PROTOCOL
        } else if self.exchange_peers.is_empty() {
            PROTOCOL
        } else {
            EXCHANGE_PROTOCOL
        }
    }

    pub fn valid(&self) -> bool {
        (1..=MAX_UNITS).contains(&self.slots)
            && self.capabilities.iter().any(|c| c == EXCHANGE) != self.exchange_peers.is_empty()
            && self.exchange_peers.len() <= 8
            && self
                .exchange_peers
                .iter()
                .all(|id| crate::config::valid_id(id))
            && self.exchange_peers.iter().collect::<BTreeSet<_>>().len()
                == self.exchange_peers.len()
            && self.plugins.len() <= MAX_WORKER_PLUGINS
            && self.plugins.iter().all(PluginArtifact::valid)
            && self.plugins.iter().collect::<BTreeSet<_>>().len() == self.plugins.len()
            && (self.plugins.is_empty() || self.capabilities.iter().any(|c| c == PLUGIN))
            && (1..=MAX_LABELS).contains(&self.capabilities.len())
            && self.capabilities.iter().all(|c| crate::config::valid_id(c))
            && self.capabilities.iter().collect::<BTreeSet<_>>().len() == self.capabilities.len()
            && crate::config::valid_id(&self.pool)
            && valid_labels(&self.labels)
            && self.cpu_millis > 0
            && self.memory_mib > 0
    }

    pub fn capacity(&self) -> UnitResources {
        UnitResources {
            slots: self.slots.into(),
            cpu_millis: self.cpu_millis,
            memory_mib: self.memory_mib,
        }
    }
}

/// Amount reserved for one unit. Also used as the running resource balance.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct UnitResources {
    pub slots: u16,
    #[serde(rename = "cpuMillis")]
    pub cpu_millis: u32,
    #[serde(rename = "memoryMiB")]
    pub memory_mib: u64,
}

impl Default for UnitResources {
    fn default() -> Self {
        Self {
            slots: 1,
            cpu_millis: 1000,
            memory_mib: 1024,
        }
    }
}

impl UnitResources {
    pub const ZERO: Self = Self {
        slots: 0,
        cpu_millis: 0,
        memory_mib: 0,
    };

    pub fn valid(&self) -> bool {
        (1..=u16::from(MAX_UNITS)).contains(&self.slots)
            && (1..=MAX_CPU_MILLIS).contains(&self.cpu_millis)
            && (1..=MAX_MEMORY_MIB).contains(&self.memory_mib)
    }

    /// True when every amount fits into an available balance.
    pub fn fits(&self, available: &Self) -> bool {
        self.slots <= available.slots
            && self.cpu_millis <= available.cpu_millis
            && self.memory_mib <= available.memory_mib
    }

    pub fn checked_add(&self, other: &Self) -> Option<Self> {
        Some(Self {
            slots: self.slots.checked_add(other.slots)?,
            cpu_millis: self.cpu_millis.checked_add(other.cpu_millis)?,
            memory_mib: self.memory_mib.checked_add(other.memory_mib)?,
        })
    }

    pub fn saturating_add(&self, other: &Self) -> Self {
        Self {
            slots: self.slots.saturating_add(other.slots),
            cpu_millis: self.cpu_millis.saturating_add(other.cpu_millis),
            memory_mib: self.memory_mib.saturating_add(other.memory_mib),
        }
    }

    pub fn checked_sub(&self, other: &Self) -> Option<Self> {
        Some(Self {
            slots: self.slots.checked_sub(other.slots)?,
            cpu_millis: self.cpu_millis.checked_sub(other.cpu_millis)?,
            memory_mib: self.memory_mib.checked_sub(other.memory_mib)?,
        })
    }
}

/// Execution and scheduling snapshot fixed by a published task version.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Scheduling {
    #[serde(default = "default_scheduling_pool")]
    pub pool: String,
    #[serde(default)]
    pub placement: Placement,
    #[serde(default)]
    pub per_unit: UnitResources,
    #[serde(default)]
    pub priority: Priority,
    #[serde(default)]
    pub algorithm: AlgorithmRef,
    /// Wall-clock limit for one plugin call. Omitted while equal to the
    /// default so digests written before this field existed stay valid.
    #[serde(
        default = "default_plugin_timeout_ms",
        skip_serializing_if = "plugin_timeout_is_default"
    )]
    pub timeout_ms: u64,
}

fn default_scheduling_pool() -> String {
    DEFAULT_POOL.to_owned()
}

impl Default for Scheduling {
    fn default() -> Self {
        Self {
            pool: DEFAULT_POOL.to_owned(),
            placement: Placement::default(),
            per_unit: UnitResources::default(),
            priority: Priority::default(),
            algorithm: AlgorithmRef::default(),
            timeout_ms: DEFAULT_PLUGIN_TIMEOUT_MS,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PlacementMode {
    #[default]
    Auto,
    Required,
    Preferred,
}

/// Node restriction for one job. Worker IDs are an allowlist in `required`
/// mode and a preference in `preferred` mode. Labels are always a hard filter.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Placement {
    #[serde(default)]
    pub mode: PlacementMode,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub worker_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub labels: BTreeMap<String, String>,
}

impl Placement {
    pub fn valid(&self) -> bool {
        self.worker_ids.len() <= MAX_WORKERS
            && self.worker_ids.iter().all(|c| crate::config::valid_id(c))
            && self.worker_ids.iter().collect::<BTreeSet<_>>().len() == self.worker_ids.len()
            && valid_labels(&self.labels)
            && match self.mode {
                PlacementMode::Auto => self.worker_ids.is_empty(),
                PlacementMode::Required | PlacementMode::Preferred => !self.worker_ids.is_empty(),
            }
    }
}

pub struct Node {
    pub session: String,
    pub resources: Resources,
    /// Maintenance drain state persisted by the Coordinator. A draining node
    /// stays live for its existing assignments, but it is never a candidate
    /// for new placements until an operator resumes scheduling.
    pub draining: bool,
}

pub type Nodes = BTreeMap<String, Node>;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Allocation {
    pub run_id: String,
    pub generation: u64,
    pub unit: u8,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Action {
    Reserve {
        capability: String,
        resources: UnitResources,
    },
    Start,
    Listen {
        peer: String,
    },
    Send {
        peer: String,
        port: u16,
    },
    Inspect,
    InspectPlugin,
    StartPlugin {
        job_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        sync_id: Option<String>,
        run: PluginRun,
        #[serde(
            default = "default_plugin_timeout_ms",
            skip_serializing_if = "plugin_timeout_is_default"
        )]
        timeout_ms: u64,
    },
    Cancel,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Order {
    pub allocation: Allocation,
    pub action: Action,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Outcome {
    Reserved,
    Rejected,
    Running,
    Listening { port: u16 },
    Connecting,
    Released,
    Failed,
    Completed { result: Value },
    PluginFailed { error: PluginError },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Receipt {
    pub allocation: Allocation,
    pub outcome: Outcome,
}

pub fn matches_batch(orders: &[Order], receipts: &[Receipt]) -> bool {
    orders.len() == receipts.len()
        && orders.iter().zip(receipts).all(|(order, receipt)| {
            order.allocation == receipt.allocation
                && matches!(
                    (&order.action, &receipt.outcome),
                    (
                        Action::Reserve { .. },
                        Outcome::Reserved | Outcome::Rejected
                    ) | (Action::Start, Outcome::Running | Outcome::Failed)
                        | (
                            Action::Listen { .. },
                            Outcome::Listening { port: 1.. } | Outcome::Failed
                        )
                        | (
                            Action::Send { .. } | Action::Inspect,
                            Outcome::Connecting | Outcome::Running | Outcome::Failed
                        )
                        | (
                            Action::StartPlugin { .. } | Action::InspectPlugin,
                            Outcome::Running
                                | Outcome::Completed { .. }
                                | Outcome::PluginFailed { .. }
                                | Outcome::Failed
                        )
                        | (Action::Cancel, Outcome::Released)
                )
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn worker(slots: u8, cpu: u32, memory: u64) -> Resources {
        Resources {
            slots,
            capabilities: vec!["probe".into()],
            exchange_peers: vec![],
            plugins: Default::default(),
            pool: DEFAULT_POOL.into(),
            labels: BTreeMap::from([("zone".into(), "east".into())]),
            cpu_millis: cpu,
            memory_mib: memory,
        }
    }

    #[test]
    fn resource_and_placement_limits_are_validated() {
        assert!(worker(8, MAX_CPU_MILLIS, MAX_MEMORY_MIB).valid());
        for broken in [
            worker(0, 1000, 1024),
            worker(9, 1000, 1024),
            worker(1, 0, 1024),
            worker(1, 1000, 0),
            Resources {
                capabilities: vec![],
                ..worker(1, 1000, 1024)
            },
            Resources {
                capabilities: vec!["x".into(), "x".into()],
                ..worker(1, 1000, 1024)
            },
            Resources {
                capabilities: vec!["bad cap".into()],
                ..worker(1, 1000, 1024)
            },
            Resources {
                plugins: vec![PluginArtifact {
                    id: "org.example.normalize".into(),
                    version: "0.1.0".into(),
                    digest: "0".repeat(64),
                }]
                .into(),
                capabilities: vec!["probe".into()],
                ..worker(1, 1000, 1024)
            },
            Resources {
                pool: "bad pool".into(),
                ..worker(1, 1000, 1024)
            },
            Resources {
                labels: BTreeMap::from([("bad key".into(), "east".into())]),
                ..worker(1, 1000, 1024)
            },
        ] {
            assert!(!broken.valid(), "expected invalid: {broken:?}");
        }
        let unit = UnitResources::default();
        assert!(unit.valid());
        assert!(!UnitResources { slots: 0, ..unit }.valid());
        assert!(
            !UnitResources {
                cpu_millis: 0,
                ..unit
            }
            .valid()
        );
        assert!(
            !UnitResources {
                memory_mib: 0,
                ..unit
            }
            .valid()
        );
        assert!(!UnitResources { slots: 9, ..unit }.valid());

        assert!(Placement::default().valid());
        assert!(
            Placement {
                mode: PlacementMode::Required,
                worker_ids: vec!["worker-a".into()],
                labels: BTreeMap::from([("zone".into(), "east".into())]),
            }
            .valid()
        );
        for broken in [
            Placement {
                mode: PlacementMode::Required,
                ..Placement::default()
            },
            Placement {
                mode: PlacementMode::Preferred,
                ..Placement::default()
            },
            Placement {
                mode: PlacementMode::Auto,
                worker_ids: vec!["worker-a".into()],
                ..Placement::default()
            },
            Placement {
                mode: PlacementMode::Required,
                worker_ids: vec!["worker-a".into(), "worker-a".into()],
                ..Placement::default()
            },
            Placement {
                mode: PlacementMode::Preferred,
                worker_ids: vec!["bad id".into()],
                ..Placement::default()
            },
        ] {
            assert!(!broken.valid(), "expected invalid: {broken:?}");
        }
    }

    #[test]
    fn async_plugin_receipts_cannot_complete_exchange_orders() {
        let mut node = worker(1, 1000, 1024);
        node.capabilities.push(PLUGIN.into());
        let plugin = PluginArtifact {
            id: "org.example.source".into(),
            version: "1.0.0".into(),
            digest: "a".repeat(64),
        };
        std::sync::Arc::make_mut(&mut node.plugins).push(plugin.clone());
        assert_eq!(node.protocol(), PLUGIN_PROTOCOL);
        let allocation = Allocation {
            run_id: "run".into(),
            unit: 0,
            generation: 1,
        };
        let accepts = |action, outcome| {
            matches_batch(
                &[Order {
                    allocation: allocation.clone(),
                    action,
                }],
                &[Receipt {
                    allocation: allocation.clone(),
                    outcome,
                }],
            )
        };
        let run = PluginRun {
            plugin,
            operation: "discover".into(),
            config: Value::Null,
            input: Value::Null,
        };
        assert!(accepts(
            Action::StartPlugin {
                job_id: "job".into(),
                sync_id: None,
                run,
                timeout_ms: DEFAULT_PLUGIN_TIMEOUT_MS,
            },
            Outcome::Running,
        ));
        let done = Outcome::Completed {
            result: Value::Null,
        };
        assert!(accepts(Action::InspectPlugin, done.clone()));
        assert!(!accepts(Action::Inspect, done));
        assert!(!accepts(Action::InspectPlugin, Outcome::Connecting));
    }

    #[test]
    fn plugin_order_requires_v8_job_identity() {
        assert_eq!(PLUGIN_PROTOCOL, 8);
        let legacy = serde_json::json!({"start_plugin":{"run":{
            "plugin":{"id":"org.example.source","version":"1.0.0","digest":"a".repeat(64)},
            "operation":"discover", "config":{}, "input":{}
        }}});
        assert!(serde_json::from_value::<Action>(legacy.clone()).is_err());
        let mut managed = legacy;
        managed["start_plugin"]["job_id"] = serde_json::json!("s-orders-1-2-sinkbase");
        managed["start_plugin"]["sync_id"] = serde_json::json!("orders");
        let order: Action = serde_json::from_value(managed.clone()).unwrap();
        assert_eq!(serde_json::to_value(order).unwrap(), managed);
    }

    #[test]
    fn resource_arithmetic_refuses_to_underflow() {
        let a = UnitResources::default();
        let b = UnitResources {
            slots: 2,
            cpu_millis: 500,
            memory_mib: 1024,
        };
        assert_eq!(a.checked_add(&b).unwrap().slots, 3);
        assert!(a.checked_sub(&b).is_none());
        assert!(b.fits(&a.checked_add(&b).unwrap()));
        assert!(!b.fits(&a));
    }

    #[test]
    fn scheduling_timeout_defaults_without_changing_legacy_json() {
        let legacy: Scheduling = serde_json::from_value(json!({
            "pool": "default",
            "placement": {"mode": "auto"},
            "perUnit": {"slots": 1, "cpuMillis": 100, "memoryMiB": 64},
            "priority": "normal",
            "algorithm": {"id": "balanced", "version": "1"}
        }))
        .unwrap();
        assert_eq!(legacy.timeout_ms, DEFAULT_PLUGIN_TIMEOUT_MS);
        let encoded = serde_json::to_value(&legacy).unwrap();
        assert!(
            encoded.get("timeoutMs").is_none(),
            "the default must be omitted so earlier digests stay valid"
        );
        let custom: Scheduling = serde_json::from_value(json!({
            "pool": "default",
            "timeoutMs": 120000
        }))
        .unwrap();
        assert_eq!(custom.timeout_ms, 120_000);
        assert_eq!(serde_json::to_value(&custom).unwrap()["timeoutMs"], 120_000);
        for invalid in [
            0,
            MIN_PLUGIN_TIMEOUT_MS - 1,
            MAX_PLUGIN_TIMEOUT_MS + 1,
            u64::MAX,
        ] {
            assert!(!valid_plugin_timeout(invalid), "{invalid}");
        }
        for valid in [
            MIN_PLUGIN_TIMEOUT_MS,
            DEFAULT_PLUGIN_TIMEOUT_MS,
            MAX_PLUGIN_TIMEOUT_MS,
        ] {
            assert!(valid_plugin_timeout(valid), "{valid}");
        }
    }
}
