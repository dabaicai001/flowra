//! Multi-input checkpoint barrier alignment.
//!
//! A checkpoint barrier is injected into every input channel of an operator.
//! Inputs whose barrier arrives early pause consuming later records: those
//! records are held in a bounded buffer until every input has delivered the
//! same barrier. Only then is the checkpoint aligned, the operator state can be
//! snapshotted, and the barrier is forwarded downstream. Releasing the barrier
//! makes the held records available again; they are processed after the
//! snapshot, never before it.
//!
//! The aligner is deterministic, transport independent and owns no I/O. It is
//! the reusable building block for streaming operator runtimes; the durable
//! commit decision, snapshot storage and recovery live in
//! [`super::checkpoint`].

use super::EngineError;
use crate::config::valid_id;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

/// Maximum number of input channels an operator may align.
pub const MAX_BARRIER_INPUTS: usize = 64;
/// Maximum number of records held across all blocked inputs while a barrier is
/// pending. Exceeding the bound is an explicit error, never a silent drop.
pub const MAX_BARRIER_BUFFERED_RECORDS: usize = 4096;

/// A checkpoint barrier that every configured input has delivered.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AlignedBarrier {
    pub generation: u64,
    pub checkpoint_id: u64,
    /// All configured inputs in their configuration order.
    pub inputs: Vec<String>,
}

/// Result of delivering one barrier to one input.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BarrierArrival {
    /// The barrier arrived on this input, but other inputs are still missing.
    Pending { waiting: Vec<String> },
    /// Every input has now delivered the same barrier.
    Aligned(AlignedBarrier),
}

/// Result of delivering one data record to one input.
#[derive(Clone, Debug, PartialEq)]
pub enum DeliverDecision {
    /// The input is not blocked; process the record now.
    Deliver(Value),
    /// The input already delivered its barrier for a pending checkpoint. The
    /// record is held until the barrier is aligned, snapshotted and released.
    Held,
}

/// Observable state of an aligner. Returned by [`BarrierAligner::status`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BarrierStatus {
    pub generation: u64,
    pub inputs: Vec<String>,
    pub pending_checkpoint: Option<u64>,
    pub aligned: bool,
    pub arrived: Vec<String>,
    pub waiting: Vec<String>,
    pub last_completed_checkpoint: Option<u64>,
    pub blocked_inputs: Vec<String>,
    pub buffered_records: BTreeMap<String, usize>,
}

#[derive(Debug)]
struct PendingBarrier {
    checkpoint_id: u64,
    arrived: BTreeSet<String>,
    aligned: bool,
}

/// One operator's alignment state for a single execution generation.
///
/// Call [`BarrierAligner::arrive`] when a barrier is received on an input,
/// [`BarrierAligner::deliver`] for every data record, take the state snapshot
/// once an [`AlignedBarrier`] is returned, then call
/// [`BarrierAligner::release`] and drain held records with
/// [`BarrierAligner::take_buffered`].
#[derive(Debug)]
pub struct BarrierAligner {
    generation: u64,
    inputs: Vec<String>,
    pending: Option<PendingBarrier>,
    last_completed: Option<u64>,
    buffered: BTreeMap<String, Vec<Value>>,
    buffered_total: usize,
    buffer_limit: usize,
}

impl BarrierAligner {
    /// Create an aligner for one generation and a non-empty set of distinct
    /// input channel identifiers. Generations are 1-based fencing tokens.
    pub fn new<I, S>(generation: u64, inputs: I) -> Result<Self, EngineError>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self::with_buffer_limit(generation, inputs, MAX_BARRIER_BUFFERED_RECORDS)
    }

    /// Same as [`Self::new`] with an explicit held-record bound, used by tests
    /// and resource-constrained callers. Zero is rejected.
    pub fn with_buffer_limit<I, S>(
        generation: u64,
        inputs: I,
        buffer_limit: usize,
    ) -> Result<Self, EngineError>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        if generation == 0 {
            return Err(EngineError::new(
                "invalid_generation",
                "barrier generation must be at least 1",
            ));
        }
        if buffer_limit == 0 || buffer_limit > MAX_BARRIER_BUFFERED_RECORDS {
            return Err(EngineError::new(
                "invalid_buffer_limit",
                format!("barrier buffer limit must be in 1..={MAX_BARRIER_BUFFERED_RECORDS}"),
            ));
        }
        let inputs: Vec<String> = inputs.into_iter().map(Into::into).collect();
        if inputs.is_empty() || inputs.len() > MAX_BARRIER_INPUTS {
            return Err(EngineError::new(
                "invalid_barrier_inputs",
                format!("an operator has between 1 and {MAX_BARRIER_INPUTS} barrier inputs"),
            ));
        }
        let mut seen = BTreeSet::new();
        for input in &inputs {
            if !valid_id(input) {
                return Err(EngineError::new(
                    "invalid_barrier_inputs",
                    "barrier input ids must be 1-64 ASCII letters, digits, '.', '_' or '-'",
                ));
            }
            if !seen.insert(input.as_str()) {
                return Err(EngineError::new(
                    "invalid_barrier_inputs",
                    format!("barrier input '{input}' is declared more than once"),
                ));
            }
        }
        let buffered = inputs
            .iter()
            .map(|input| (input.clone(), Vec::new()))
            .collect();
        Ok(Self {
            generation,
            inputs,
            pending: None,
            last_completed: None,
            buffered,
            buffered_total: 0,
            buffer_limit,
        })
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn inputs(&self) -> &[String] {
        &self.inputs
    }

    pub fn last_completed(&self) -> Option<u64> {
        self.last_completed
    }

    pub fn pending_checkpoint(&self) -> Option<u64> {
        self.pending.as_ref().map(|pending| pending.checkpoint_id)
    }

    /// The current aligned barrier, if all inputs have delivered it and it has
    /// not been released yet.
    pub fn take_aligned(&self) -> Option<AlignedBarrier> {
        let pending = self.pending.as_ref()?;
        if !pending.aligned {
            return None;
        }
        Some(AlignedBarrier {
            generation: self.generation,
            checkpoint_id: pending.checkpoint_id,
            inputs: self.inputs.clone(),
        })
    }

    /// True while `input` has delivered a pending barrier and is paused.
    pub fn is_blocked(&self, input: &str) -> bool {
        self.pending
            .as_ref()
            .is_some_and(|pending| pending.arrived.contains(input))
    }

    pub fn buffered_count(&self, input: &str) -> usize {
        self.buffered.get(input).map_or(0, Vec::len)
    }

    pub fn status(&self) -> BarrierStatus {
        let arrived: Vec<String> = self
            .pending
            .as_ref()
            .map(|pending| {
                self.inputs
                    .iter()
                    .filter(|input| pending.arrived.contains(*input))
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        let waiting: Vec<String> = self
            .inputs
            .iter()
            .filter(|input| !arrived.contains(input))
            .cloned()
            .collect();
        let blocked_inputs = self
            .inputs
            .iter()
            .filter(|input| self.is_blocked(input))
            .cloned()
            .collect();
        let buffered_records = self
            .inputs
            .iter()
            .map(|input| (input.clone(), self.buffered_count(input)))
            .collect();
        BarrierStatus {
            generation: self.generation,
            inputs: self.inputs.clone(),
            pending_checkpoint: self.pending_checkpoint(),
            aligned: self.pending.as_ref().is_some_and(|pending| pending.aligned),
            arrived,
            waiting,
            last_completed_checkpoint: self.last_completed,
            blocked_inputs,
            buffered_records,
        }
    }

    fn known_input(&self, input: &str) -> Result<(), EngineError> {
        if self.inputs.iter().any(|candidate| candidate == input) {
            Ok(())
        } else {
            Err(EngineError::new(
                "unknown_input",
                format!("input '{input}' is not one of this operator's barrier inputs"),
            ))
        }
    }

    fn barrier_info(&self, checkpoint_id: u64) -> AlignedBarrier {
        AlignedBarrier {
            generation: self.generation,
            checkpoint_id,
            inputs: self.inputs.clone(),
        }
    }

    fn waiting(&self) -> Vec<String> {
        let Some(pending) = &self.pending else {
            return Vec::new();
        };
        self.inputs
            .iter()
            .filter(|input| !pending.arrived.contains(*input))
            .cloned()
            .collect()
    }

    /// Deliver checkpoint barrier `checkpoint_id` on `input`.
    ///
    /// Repeated deliveries of the same barrier on an input are idempotent.
    /// Barriers must be strictly newer than the last released checkpoint. A
    /// newer barrier cannot skip ahead while an older one is still pending,
    /// and a barrier from an already completed checkpoint is rejected.
    pub fn arrive(
        &mut self,
        input: &str,
        checkpoint_id: u64,
    ) -> Result<BarrierArrival, EngineError> {
        self.known_input(input)?;
        if checkpoint_id == 0 {
            return Err(EngineError::new(
                "invalid_checkpoint",
                "checkpoint ids start at 1",
            ));
        }
        if let Some(pending) = &mut self.pending {
            if checkpoint_id < pending.checkpoint_id {
                return Err(EngineError::new(
                    "barrier_out_of_order",
                    format!(
                        "barrier {checkpoint_id} arrived after barrier {} on input '{input}'",
                        pending.checkpoint_id
                    ),
                ));
            }
            if checkpoint_id > pending.checkpoint_id {
                return Err(EngineError::new(
                    "barrier_conflict",
                    format!(
                        "barrier {checkpoint_id} cannot arrive while barrier {} is still aligning",
                        pending.checkpoint_id
                    ),
                ));
            }
            pending.arrived.insert(input.to_owned());
            if pending.arrived.len() == self.inputs.len() {
                pending.aligned = true;
            }
            let checkpoint = pending.checkpoint_id;
            let aligned = pending.aligned;
            if aligned {
                return Ok(BarrierArrival::Aligned(self.barrier_info(checkpoint)));
            }
            return Ok(BarrierArrival::Pending {
                waiting: self.waiting(),
            });
        }
        if let Some(last) = self.last_completed
            && checkpoint_id <= last
        {
            return Err(EngineError::new(
                "barrier_out_of_order",
                format!(
                    "barrier {checkpoint_id} was already completed or superseded by barrier {last}"
                ),
            ));
        }
        let aligned = self.inputs.len() == 1;
        let mut arrived = BTreeSet::new();
        arrived.insert(input.to_owned());
        self.pending = Some(PendingBarrier {
            checkpoint_id,
            arrived,
            aligned,
        });
        if aligned {
            Ok(BarrierArrival::Aligned(self.barrier_info(checkpoint_id)))
        } else {
            Ok(BarrierArrival::Pending {
                waiting: self.waiting(),
            })
        }
    }

    /// Deliver one data record on `input`. Once the input has delivered its
    /// pending barrier (including while the barrier is aligned but not yet
    /// released), records are held in arrival order under the shared bound.
    pub fn deliver(&mut self, input: &str, record: Value) -> Result<DeliverDecision, EngineError> {
        self.known_input(input)?;
        if self.is_blocked(input) {
            if self.buffered_total >= self.buffer_limit {
                return Err(EngineError::new(
                    "barrier_buffer_exceeded",
                    format!(
                        "at most {} records may be held across blocked inputs while a barrier is pending",
                        self.buffer_limit
                    ),
                ));
            }
            if let Some(queue) = self.buffered.get_mut(input) {
                queue.push(record);
            }
            self.buffered_total += 1;
            return Ok(DeliverDecision::Held);
        }
        Ok(DeliverDecision::Deliver(record))
    }

    /// Release an aligned barrier after the operator state snapshot has been
    /// taken. Blocked inputs become unblocked; held records remain available
    /// through [`Self::take_buffered`] and are processed after the snapshot.
    pub fn release(&mut self) -> Result<AlignedBarrier, EngineError> {
        let Some(pending) = &self.pending else {
            return Err(EngineError::new(
                "no_pending_barrier",
                "no checkpoint barrier is pending",
            ));
        };
        if !pending.aligned {
            let waiting = self.waiting().join(", ");
            return Err(EngineError::new(
                "barrier_not_aligned",
                format!(
                    "barrier {} is still waiting for inputs: {waiting}",
                    pending.checkpoint_id
                ),
            ));
        }
        let checkpoint_id = pending.checkpoint_id;
        self.pending = None;
        self.last_completed = Some(checkpoint_id);
        Ok(self.barrier_info(checkpoint_id))
    }

    /// Take the records held on `input` after its barrier was released, in
    /// arrival order. Taking held records while a barrier is still pending is
    /// rejected: they must not overtake the snapshot or the barrier.
    pub fn take_buffered(&mut self, input: &str) -> Result<Vec<Value>, EngineError> {
        self.known_input(input)?;
        if let Some(pending) = &self.pending {
            return Err(EngineError::new(
                "barrier_pending",
                format!(
                    "held records cannot be released before barrier {} is released",
                    pending.checkpoint_id
                ),
            ));
        }
        let records = self
            .buffered
            .get_mut(input)
            .map(std::mem::take)
            .unwrap_or_default();
        self.buffered_total = self.buffered_total.saturating_sub(records.len());
        Ok(records)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::state::StateStore;
    use serde_json::json;

    #[test]
    fn early_barrier_holds_later_records_until_every_input_aligns() {
        let mut aligner = BarrierAligner::new(1, ["left", "right"]).unwrap();
        assert_eq!(
            aligner.deliver("left", json!({"n": 1})).unwrap(),
            DeliverDecision::Deliver(json!({"n": 1}))
        );
        assert_eq!(
            aligner.deliver("right", json!({"n": 2})).unwrap(),
            DeliverDecision::Deliver(json!({"n": 2}))
        );
        assert_eq!(
            aligner.arrive("left", 1).unwrap(),
            BarrierArrival::Pending {
                waiting: vec!["right".into()]
            }
        );
        // Left has seen the barrier and pauses. Its later records are held.
        assert!(aligner.is_blocked("left"));
        assert!(!aligner.is_blocked("right"));
        assert_eq!(
            aligner.deliver("left", json!({"n": 3})).unwrap(),
            DeliverDecision::Held
        );
        // Right has not delivered its barrier yet, so earlier records still flow.
        assert_eq!(
            aligner.deliver("right", json!({"n": 4})).unwrap(),
            DeliverDecision::Deliver(json!({"n": 4}))
        );
        // Duplicate delivery of the same barrier is idempotent.
        assert_eq!(
            aligner.arrive("left", 1).unwrap(),
            BarrierArrival::Pending {
                waiting: vec!["right".into()]
            }
        );
        let aligned = match aligner.arrive("right", 1).unwrap() {
            BarrierArrival::Aligned(aligned) => aligned,
            other => panic!("expected aligned barrier, got {other:?}"),
        };
        assert_eq!(aligned.checkpoint_id, 1);
        assert_eq!(aligned.generation, 1);
        assert_eq!(aligned.inputs, vec!["left", "right"]);
        assert_eq!(aligner.take_aligned(), Some(aligned.clone()));
        // Data on both inputs stays blocked until the snapshot is taken and
        // the barrier is released.
        assert_eq!(
            aligner.deliver("left", json!({"n": 5})).unwrap(),
            DeliverDecision::Held
        );
        assert_eq!(
            aligner.deliver("right", json!({"n": 6})).unwrap(),
            DeliverDecision::Held
        );
        assert_eq!(
            aligner.take_buffered("left").unwrap_err().code,
            "barrier_pending"
        );
        assert_eq!(aligner.release().unwrap(), aligned);
        assert_eq!(aligner.last_completed(), Some(1));
        assert_eq!(aligner.pending_checkpoint(), None);
        assert_eq!(
            aligner.deliver("left", json!({"n": 7})).unwrap(),
            DeliverDecision::Deliver(json!({"n": 7}))
        );
        assert_eq!(
            aligner.take_buffered("left").unwrap(),
            vec![json!({"n": 3}), json!({"n": 5})]
        );
        assert_eq!(
            aligner.take_buffered("right").unwrap(),
            vec![json!({"n": 6})]
        );
        assert!(aligner.take_buffered("left").unwrap().is_empty());
        assert_eq!(aligner.status().buffered_records["left"], 0);
    }

    #[test]
    fn barriers_must_be_newer_and_duplicates_are_idempotent() {
        let mut aligner = BarrierAligner::new(2, ["only"]).unwrap();
        let aligned = match aligner.arrive("only", 5).unwrap() {
            BarrierArrival::Aligned(aligned) => aligned,
            other => panic!("expected immediate alignment, got {other:?}"),
        };
        assert_eq!(aligned.checkpoint_id, 5);
        // Repeating the arrival while aligned is idempotent.
        assert_eq!(
            aligner.arrive("only", 5).unwrap(),
            BarrierArrival::Aligned(aligned.clone())
        );
        assert_eq!(aligner.release().unwrap(), aligned);
        assert_eq!(aligner.release().unwrap_err().code, "no_pending_barrier");
        // Completed or older checkpoints cannot be replayed, including gaps.
        assert_eq!(
            aligner.arrive("only", 5).unwrap_err().code,
            "barrier_out_of_order"
        );
        assert_eq!(
            aligner.arrive("only", 4).unwrap_err().code,
            "barrier_out_of_order"
        );
        assert_eq!(
            aligner.arrive("only", 0).unwrap_err().code,
            "invalid_checkpoint"
        );
        assert_eq!(
            aligner.arrive("other", 6).unwrap_err().code,
            "unknown_input"
        );
        assert_eq!(
            aligner.deliver("other", json!(1)).unwrap_err().code,
            "unknown_input"
        );
        // Skipping an unused checkpoint number is allowed, but once one is
        // pending no newer or older barrier may overtake it.
        let mut multi = BarrierAligner::new(2, ["a", "b"]).unwrap();
        assert_eq!(
            multi.arrive("a", 10).unwrap(),
            BarrierArrival::Pending {
                waiting: vec!["b".into()]
            }
        );
        assert_eq!(
            multi.arrive("b", 9).unwrap_err().code,
            "barrier_out_of_order"
        );
        assert_eq!(multi.arrive("b", 11).unwrap_err().code, "barrier_conflict");
        assert_eq!(multi.arrive("a", 11).unwrap_err().code, "barrier_conflict");
        assert_eq!(multi.release().unwrap_err().code, "barrier_not_aligned");
        assert!(matches!(
            multi.arrive("b", 10).unwrap(),
            BarrierArrival::Aligned(_)
        ));
        assert_eq!(multi.release().unwrap().checkpoint_id, 10);
        assert_eq!(
            multi.arrive("a", 11).unwrap(),
            BarrierArrival::Pending {
                waiting: vec!["b".into()]
            }
        );
    }

    #[test]
    fn invalid_configuration_and_buffer_bounds_fail_closed() {
        for (generation, inputs, code) in [
            (0, vec!["a"], "invalid_generation"),
            (1, vec![], "invalid_barrier_inputs"),
            (1, vec!["bad id"], "invalid_barrier_inputs"),
            (1, vec!["a", "a"], "invalid_barrier_inputs"),
        ] {
            assert_eq!(
                BarrierAligner::new(generation, inputs).unwrap_err().code,
                code
            );
        }
        let too_many: Vec<String> = (0..=MAX_BARRIER_INPUTS).map(|i| format!("in{i}")).collect();
        assert_eq!(
            BarrierAligner::new(1, too_many).unwrap_err().code,
            "invalid_barrier_inputs"
        );
        assert_eq!(
            BarrierAligner::with_buffer_limit(1, ["a"], 0)
                .unwrap_err()
                .code,
            "invalid_buffer_limit"
        );
        let mut bounded = BarrierAligner::with_buffer_limit(1, ["a", "b"], 2).unwrap();
        bounded.arrive("a", 1).unwrap();
        assert_eq!(
            bounded.deliver("a", json!(1)).unwrap(),
            DeliverDecision::Held
        );
        assert_eq!(
            bounded.deliver("a", json!(2)).unwrap(),
            DeliverDecision::Held
        );
        // The third held record exceeds the bound; the first two stay intact.
        assert_eq!(
            bounded.deliver("a", json!(3)).unwrap_err().code,
            "barrier_buffer_exceeded"
        );
        assert_eq!(bounded.buffered_count("a"), 2);
        bounded.arrive("b", 1).unwrap();
        bounded.release().unwrap();
        assert_eq!(
            bounded.take_buffered("a").unwrap(),
            vec![json!(1), json!(2)]
        );
        assert_eq!(bounded.buffered_count("a"), 0);
    }

    #[test]
    fn aligned_snapshot_excludes_records_held_behind_the_barrier() {
        // A two-input stateful operator accumulates every record into keyed
        // state. Barriers arrive on `left` first; state frozen once both
        // align must contain only pre-barrier records.
        let mut aligner = BarrierAligner::new(1, ["left", "right"]).unwrap();
        let mut state = StateStore::new();
        let state_id = "task/agg";
        let key = json!({"region": "east"});
        let process =
            |aligner: &mut BarrierAligner, state: &mut StateStore, input: &str, amount: i64| {
                if let DeliverDecision::Deliver(record) =
                    aligner.deliver(input, json!({"amount": amount})).unwrap()
                {
                    let previous = state
                        .keyed_get(state_id, &key, "sum")
                        .unwrap()
                        .and_then(|value| value.as_i64())
                        .unwrap_or(0);
                    state
                        .keyed_put(
                            state_id,
                            &key,
                            "sum",
                            json!(previous + record["amount"].as_i64().unwrap()),
                        )
                        .unwrap();
                }
            };
        process(&mut aligner, &mut state, "left", 10);
        process(&mut aligner, &mut state, "right", 20);
        assert_eq!(
            state.keyed_get(state_id, &key, "sum").unwrap(),
            Some(json!(30))
        );

        assert!(matches!(
            aligner.arrive("left", 1).unwrap(),
            BarrierArrival::Pending { .. }
        ));
        // This post-barrier record on the early input is held, not applied.
        process(&mut aligner, &mut state, "left", 5);
        process(&mut aligner, &mut state, "right", 7); // before right's barrier
        assert_eq!(
            state.keyed_get(state_id, &key, "sum").unwrap(),
            Some(json!(37))
        );
        let aligned = match aligner.arrive("right", 1).unwrap() {
            BarrierArrival::Aligned(aligned) => aligned,
            other => panic!("expected aligned barrier, got {other:?}"),
        };
        assert_eq!(aligned.checkpoint_id, 1);
        // Freeze operator state and timers exactly at alignment.
        let frozen = state.snapshot();
        let frozen_digest = state.snapshot_digest();
        assert!(aligner.take_buffered("left").unwrap_err().code == "barrier_pending");
        aligner.release().unwrap();
        // Only after the snapshot is frozen are held records processed.
        let held = aligner.take_buffered("left").unwrap();
        assert_eq!(held, vec![json!({"amount": 5})]);
        state.keyed_put(state_id, &key, "sum", json!(42)).unwrap();
        assert_ne!(state.snapshot_digest(), frozen_digest);

        // Restoring the frozen snapshot yields the aligned state, not the
        // state after any post-barrier record was applied.
        let restored = StateStore::restore(&frozen).unwrap();
        assert_eq!(restored.snapshot_digest(), frozen_digest);
        assert_eq!(
            restored.keyed_get(state_id, &key, "sum").unwrap(),
            Some(json!(37))
        );
    }
}
