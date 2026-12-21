mod executor;
mod scheduler;
mod store;

pub(crate) use executor::Executor;
pub(crate) use scheduler::Scheduler;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub const MAX_UNITS: u8 = 8;
pub const PROTOCOL: u16 = 2;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Resources {
    pub slots: u8,
    pub capabilities: Vec<String>,
}

impl Resources {
    pub fn valid(&self) -> bool {
        (1..=MAX_UNITS).contains(&self.slots)
            && (1..=8).contains(&self.capabilities.len())
            && self.capabilities.iter().all(|c| crate::config::valid_id(c))
    }
}

pub struct Node {
    pub session: String,
    pub resources: Resources,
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
    Reserve { capability: String },
    Start,
    Cancel,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Order {
    pub allocation: Allocation,
    pub action: Action,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    Reserved,
    Rejected,
    Running,
    Released,
    Failed,
}

#[derive(Debug, Serialize, Deserialize)]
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
                    (&order.action, receipt.outcome),
                    (
                        Action::Reserve { .. },
                        Outcome::Reserved | Outcome::Rejected
                    ) | (Action::Start, Outcome::Running | Outcome::Failed)
                        | (Action::Cancel, Outcome::Released)
                )
        })
}
