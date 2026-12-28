//! Deterministic bounded reference execution for the built-in F08 operators.
//!
//! This module is the executable specification of the built-in operator
//! contracts. It drives the same [`StateStore`] that later milestones persist
//! and keeps every collection ordered, so running the same input twice (or in
//! two processes) yields identical outputs, late records and state digests.
//! It does not perform I/O, spawn tasks or write to any target; plugin nodes
//! and real runs stay on independent Workers.

use super::key::canonical_key;
use super::state::StateStore;
use super::{ChangeMode, CompiledNode, CompiledPlan, EngineError};
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;

/// Upper bound on records delivered to operators during one reference run.
pub const MAX_REFERENCE_RECORDS: usize = 4096;

/// Reference runner for plans made only of built-in operators.
#[derive(Clone, Debug)]
pub struct ReferenceRunner {
    plan: CompiledPlan,
    nodes: BTreeMap<String, CompiledNode>,
    downstream: BTreeMap<String, Vec<String>>,
    state: StateStore,
    outputs: BTreeMap<String, Vec<Value>>,
    late: BTreeMap<String, Vec<Value>>,
    processed: usize,
}

/// Only invoked for a cache miss in an explicitly configured lookup join.
/// The key is an object keyed by the dimension columns. Only an authoritative
/// empty result may return None; errors abort the page.
pub type Lookup<'a> = dyn FnMut(&str, &Value) -> Result<Option<Value>, EngineError> + 'a;

fn unavailable(_: &str, _: &Value) -> Result<Option<Value>, EngineError> {
    Err(EngineError::new(
        "lookup_unavailable",
        "no Worker lookup resolver",
    ))
}

enum WindowStep {
    Buffered,
    Late,
}

impl ReferenceRunner {
    /// Create a runner with empty state for a compiled built-in-only plan.
    pub fn new(plan: &CompiledPlan) -> Result<Self, EngineError> {
        let mut nodes = BTreeMap::new();
        for node in &plan.nodes {
            let Some(operator) = &node.operator else {
                return Err(EngineError::new(
                    "reference_operator_unavailable",
                    format!(
                        "node '{}' is not a built-in operator; plugin nodes execute on Workers",
                        node.id
                    ),
                ));
            };
            if node.kind != "builtin"
                || !matches!(
                    operator.id.as_str(),
                    "flowra.change-input"
                        | "flowra.keyed-sum"
                        | "flowra.tumbling-window"
                        | "flowra.interval-join"
                        | "flowra.lookup-join"
                        | "flowra.changelog-encode"
                        | "flowra.append-sink"
                        | "flowra.changelog-sink"
                )
            {
                return Err(EngineError::new(
                    "reference_operator_unavailable",
                    format!(
                        "reference runner does not implement operator '{}' on node '{}'",
                        operator.id, node.id
                    ),
                ));
            }
            nodes.insert(node.id.clone(), node.clone());
        }
        let mut downstream: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for edge in &plan.edges {
            if !nodes.contains_key(&edge.from) || !nodes.contains_key(&edge.to) {
                return Err(EngineError::new(
                    "invalid_plan",
                    "plan edge references a node outside the plan",
                ));
            }
            downstream
                .entry(edge.from.clone())
                .or_default()
                .push(edge.to.clone());
        }
        Ok(Self {
            plan: plan.clone(),
            nodes,
            downstream,
            state: StateStore::new(),
            outputs: BTreeMap::new(),
            late: BTreeMap::new(),
            processed: 0,
        })
    }

    /// Restore a runner from a snapshot produced by [`Self::state_snapshot`].
    pub fn restore(plan: &CompiledPlan, snapshot: &Value) -> Result<Self, EngineError> {
        let mut runner = Self::new(plan)?;
        runner.state = StateStore::restore(snapshot)?;
        Ok(runner)
    }

    /// Feed records into a built-in logical input node.
    pub fn feed(&mut self, node_id: &str, records: &[Value]) -> Result<(), EngineError> {
        self.feed_with_lookup(node_id, records, &mut unavailable)
    }

    /// The caller owns the transaction and discards the runner on any failure.
    pub fn feed_with_lookup(
        &mut self,
        node_id: &str,
        records: &[Value],
        resolver: &mut Lookup<'_>,
    ) -> Result<(), EngineError> {
        let node = self.nodes.get(node_id).cloned().ok_or_else(|| {
            EngineError::new(
                "unknown_node",
                format!("node '{node_id}' is not in the plan"),
            )
        })?;
        if node.operator.as_ref().map(|operator| operator.id.as_str())
            != Some("flowra.change-input")
        {
            return Err(EngineError::new(
                "invalid_source",
                format!("node '{node_id}' is not a flowra.change-input node"),
            ));
        }
        let mode = node.produces.ok_or_else(|| {
            EngineError::new("invalid_operator_config", "change input has no output mode")
        })?;
        for record in records {
            self.bump()?;
            match mode {
                ChangeMode::Append => {
                    if !record.is_object() {
                        return Err(invalid_record("append records must be JSON objects"));
                    }
                }
                ChangeMode::Retract => {
                    validate_retract_record(record)?;
                }
                ChangeMode::Upsert => {
                    validate_upsert_record(record)?;
                }
            }
            self.emit(node_id, record.clone(), resolver)?;
        }
        Ok(())
    }

    /// Advance event time and emit rows for every due timer in deterministic
    /// `(timestamp, registration sequence)` order. Returns the number of fired
    /// timers.
    pub fn advance_watermark(&mut self, timestamp_ms: i64) -> Result<usize, EngineError> {
        let fired = self.state.advance_watermark(timestamp_ms)?;
        let count = fired.len();
        for timer in fired {
            let Some(node) = self
                .nodes
                .values()
                .find(|node| {
                    node.state_id == timer.state_id
                        && node.operator.as_ref().map(|operator| operator.id.as_str())
                            == Some("flowra.tumbling-window")
                })
                .cloned()
            else {
                return Err(EngineError::new(
                    "invalid_state_timer",
                    format!("timer references unknown window state '{}'", timer.state_id),
                ));
            };
            let (group_by, size_ms, lateness_ms) = window_config(&node)?;
            let Value::Array(group_values) = &timer.key else {
                return Err(EngineError::new(
                    "invalid_state_timer",
                    "window timer key must be the group-key array",
                ));
            };
            if group_values.len() != group_by.len() {
                return Err(EngineError::new(
                    "invalid_state_timer",
                    "window timer key width does not match groupBy",
                ));
            }
            let end = timer.timestamp_ms.checked_sub(lateness_ms).ok_or_else(|| {
                EngineError::new("invalid_state_timer", "timer timestamp underflow")
            })?;
            let start = end
                .checked_sub(size_ms)
                .ok_or_else(|| EngineError::new("invalid_state_timer", "timer window underflow"))?;
            let window_key = start.to_string();
            let current =
                self.state
                    .keyed_map_get(&node.state_id, &timer.key, "window_sum", &window_key)?;
            let Some(current) = current else {
                // A timer whose state was explicitly cleared has nothing to emit.
                continue;
            };
            let Some(sum) = current.as_i64() else {
                return Err(EngineError::new(
                    "invalid_state",
                    "window sum state must be a signed 64-bit integer",
                ));
            };
            self.state
                .keyed_map_remove(&node.state_id, &timer.key, "window_sum", &window_key)?;
            let mut row = Map::new();
            for (field, value) in group_by.iter().zip(group_values) {
                row.insert(field.clone(), value.clone());
            }
            row.insert("windowStart".to_owned(), json!(start));
            row.insert("windowEnd".to_owned(), json!(end));
            row.insert("sum".to_owned(), json!(sum));
            self.emit(&node.id, Value::Object(row), &mut unavailable)?;
        }
        // Event-time retention: prune join buffers and lookup TTL entries once
        // the watermark has moved past their expiry instant. Nodes are visited
        // in stable node-ID order.
        let join_nodes: Vec<CompiledNode> = self
            .nodes
            .values()
            .filter(|node| {
                matches!(
                    node.operator.as_ref().map(|operator| operator.id.as_str()),
                    Some("flowra.interval-join" | "flowra.lookup-join")
                )
            })
            .cloned()
            .collect();
        for node in join_nodes {
            match node.operator.as_ref().map(|operator| operator.id.as_str()) {
                Some("flowra.interval-join") => {
                    prune_interval_join(&mut self.state, &node, timestamp_ms)?;
                }
                Some("flowra.lookup-join") => {
                    prune_lookup_join(&mut self.state, &node, timestamp_ms)?;
                }
                _ => {}
            }
        }
        Ok(count)
    }

    /// Records collected at terminal nodes (sinks and terminal operators).
    pub fn outputs(&self) -> &BTreeMap<String, Vec<Value>> {
        &self.outputs
    }

    /// Late records observed by tumbling-window and interval-join nodes, keyed
    /// by node ID. A record is late once the watermark has moved past the
    /// instant at which it can still contribute to a result.
    pub fn late(&self) -> &BTreeMap<String, Vec<Value>> {
        &self.late
    }

    pub fn state(&self) -> &StateStore {
        &self.state
    }

    /// Canonical snapshot of the runner's state and timers.
    pub fn state_snapshot(&self) -> Value {
        self.state.snapshot()
    }

    /// SHA-256 of the canonical snapshot bytes.
    pub fn state_digest(&self) -> String {
        self.state.snapshot_digest()
    }

    fn bump(&mut self) -> Result<(), EngineError> {
        if self.processed >= MAX_REFERENCE_RECORDS {
            return Err(EngineError::new(
                "reference_limit_exceeded",
                format!("reference execution processes at most {MAX_REFERENCE_RECORDS} records"),
            ));
        }
        self.processed += 1;
        Ok(())
    }

    fn emit(
        &mut self,
        from: &str,
        record: Value,
        resolver: &mut Lookup<'_>,
    ) -> Result<(), EngineError> {
        let targets = self.downstream.get(from).cloned().unwrap_or_default();
        if targets.is_empty() {
            self.outputs
                .entry(from.to_owned())
                .or_default()
                .push(record);
            return Ok(());
        }
        for target in targets {
            self.deliver(from, &target, record.clone(), resolver)?;
        }
        Ok(())
    }

    fn deliver(
        &mut self,
        from: &str,
        node_id: &str,
        record: Value,
        resolver: &mut Lookup<'_>,
    ) -> Result<(), EngineError> {
        self.bump()?;
        let node = self.nodes.get(node_id).cloned().ok_or_else(|| {
            EngineError::new(
                "unknown_node",
                format!("node '{node_id}' is not in the plan"),
            )
        })?;
        let operator = node
            .operator
            .as_ref()
            .map(|operator| operator.id.as_str())
            .unwrap_or_default();
        match operator {
            "flowra.change-input" => Err(EngineError::new(
                "invalid_plan",
                format!("source node '{node_id}' cannot receive records"),
            )),
            "flowra.append-sink" | "flowra.changelog-sink" => {
                self.outputs
                    .entry(node_id.to_owned())
                    .or_default()
                    .push(record);
                Ok(())
            }
            "flowra.changelog-encode" => {
                let input_mode = self.plan.input_mode(node_id).ok_or_else(|| {
                    EngineError::new("invalid_plan", "encoder node has no input mode")
                })?;
                let encoded = encode_changelog(input_mode, &record)?;
                self.emit(node_id, encoded, resolver)
            }
            "flowra.keyed-sum" => {
                let input_mode = self.plan.input_mode(node_id).ok_or_else(|| {
                    EngineError::new("invalid_plan", "keyed-sum node has no input mode")
                })?;
                let produced = keyed_sum_step(&mut self.state, &node, input_mode, &record)?;
                for item in produced {
                    self.emit(node_id, item, resolver)?;
                }
                Ok(())
            }
            "flowra.tumbling-window" => match window_step(&mut self.state, &node, &record)? {
                WindowStep::Buffered => Ok(()),
                WindowStep::Late => {
                    self.late
                        .entry(node_id.to_owned())
                        .or_default()
                        .push(record);
                    Ok(())
                }
            },
            "flowra.interval-join" => {
                match interval_join_step(&mut self.state, &node, from, &record)? {
                    JoinOutcome::Outputs(outputs) => {
                        for output in outputs {
                            self.emit(node_id, output, resolver)?;
                        }
                    }
                    JoinOutcome::Late => {
                        self.late
                            .entry(node_id.to_owned())
                            .or_default()
                            .push(record);
                    }
                }
                Ok(())
            }
            "flowra.lookup-join" => {
                let input_mode = self
                    .nodes
                    .get(from)
                    .and_then(|source| source.produces)
                    .ok_or_else(|| {
                        EngineError::new(
                            "invalid_plan",
                            format!("lookup-join input '{from}' has no change mode"),
                        )
                    })?;
                let JoinOutcome::Outputs(outputs) =
                    lookup_join_step(&mut self.state, &node, from, input_mode, &record, resolver)?
                else {
                    return Err(EngineError::new(
                        "invalid_plan",
                        "lookup-join cannot emit late output",
                    ));
                };
                for output in outputs {
                    self.emit(node_id, output, resolver)?;
                }
                Ok(())
            }
            other => Err(EngineError::new(
                "reference_operator_unavailable",
                format!("reference runner does not implement operator '{other}'"),
            )),
        }
    }
}

enum JoinOutcome {
    Outputs(Vec<Value>),
    Late,
}

fn invalid_record(message: impl Into<String>) -> EngineError {
    EngineError::new("invalid_record", message)
}

fn image<'a>(
    object: &'a Map<String, Value>,
    key: &str,
) -> Result<Option<&'a Map<String, Value>>, EngineError> {
    match object.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Object(image)) => Ok(Some(image)),
        Some(_) => Err(invalid_record(format!(
            "change field '{key}' must be an object or null"
        ))),
    }
}

type ChangeImages<'a> = (
    Option<&'a Map<String, Value>>,
    Option<&'a Map<String, Value>>,
);

/// Validate a retract-mode change: `{before?: row|null, after?: row|null}`
/// with at least one non-null object image and no other fields.
fn validate_retract_record(record: &Value) -> Result<ChangeImages<'_>, EngineError> {
    let Some(object) = record.as_object() else {
        return Err(invalid_record(
            "retract changes must be objects with before/after images",
        ));
    };
    for key in object.keys() {
        if key != "before" && key != "after" {
            return Err(invalid_record(format!(
                "unexpected field '{key}' in a retract change; only before and after are allowed"
            )));
        }
    }
    let before = image(object, "before")?;
    let after = image(object, "after")?;
    if before.is_none() && after.is_none() {
        return Err(invalid_record(
            "retract change must carry a before or an after image",
        ));
    }
    Ok((before, after))
}

/// Validate an upsert-mode change: `{op, key, after?}`. `key` is the keyed
/// identity extracted from the row; `after` is required for insert/update.
fn validate_upsert_record(record: &Value) -> Result<(), EngineError> {
    let Some(object) = record.as_object() else {
        return Err(invalid_record(
            "upsert changes must be objects with op/key/after",
        ));
    };
    for key in object.keys() {
        if !matches!(key.as_str(), "op" | "key" | "after") {
            return Err(invalid_record(format!(
                "unexpected field '{key}' in an upsert change; only op, key and after are allowed"
            )));
        }
    }
    let Some(op) = object.get("op").and_then(Value::as_str) else {
        return Err(invalid_record("upsert change requires op"));
    };
    if !matches!(op, "insert" | "update" | "delete") {
        return Err(invalid_record("upsert op must be insert, update or delete"));
    }
    let Some(key) = object.get("key").and_then(Value::as_object) else {
        return Err(invalid_record("upsert change requires a key object"));
    };
    if key.is_empty() || key.keys().any(|name| name.is_empty()) {
        return Err(invalid_record(
            "upsert key must contain at least one non-empty field name",
        ));
    }
    let after = image(object, "after")?;
    if op == "insert" || op == "update" {
        if after.is_none() {
            return Err(invalid_record(format!(
                "upsert {op} change requires an after image"
            )));
        }
    } else if after.is_some() {
        return Err(invalid_record(
            "upsert delete change must not carry an after image",
        ));
    }
    Ok(())
}

fn encode_changelog(input_mode: ChangeMode, record: &Value) -> Result<Value, EngineError> {
    match input_mode {
        ChangeMode::Retract => {
            let (before, after) = validate_retract_record(record)?;
            let op = match (&before, &after) {
                (None, Some(_)) => "insert",
                (Some(_), None) => "delete",
                (Some(_), Some(_)) => "update",
                (None, None) => return Err(invalid_record("retract change needs an image")),
            };
            Ok(json!({
                "op": op,
                "before": before.map(|image| Value::Object(image.clone())),
                "after": after.map(|image| Value::Object(image.clone())),
            }))
        }
        ChangeMode::Upsert => {
            validate_upsert_record(record)?;
            let object = record.as_object().expect("validated object");
            Ok(json!({
                "op": object.get("op"),
                "key": object.get("key"),
                "after": object.get("after").cloned().unwrap_or(Value::Null),
            }))
        }
        ChangeMode::Append => Err(EngineError::new(
            "invalid_plan",
            "changelog-encode does not accept append input",
        )),
    }
}

fn operator_config(node: &CompiledNode) -> Result<&Map<String, Value>, EngineError> {
    node.config.as_object().ok_or_else(|| {
        EngineError::new(
            "invalid_operator_config",
            "operator config must be an object",
        )
    })
}

fn config_fields(node: &CompiledNode, key: &str) -> Result<Vec<String>, EngineError> {
    let config = operator_config(node)?;
    let Some(items) = config.get(key).and_then(Value::as_array) else {
        return Err(EngineError::new(
            "invalid_operator_config",
            format!("operator config requires array '{key}'"),
        ));
    };
    items
        .iter()
        .map(|item| {
            item.as_str().map(str::to_owned).ok_or_else(|| {
                EngineError::new(
                    "invalid_operator_config",
                    format!("'{key}' entries must be strings"),
                )
            })
        })
        .collect()
}

fn config_string(node: &CompiledNode, key: &str) -> Result<String, EngineError> {
    let config = operator_config(node)?;
    config
        .get(key)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| {
            EngineError::new(
                "invalid_operator_config",
                format!("operator config requires string '{key}'"),
            )
        })
}

fn config_integer(node: &CompiledNode, key: &str) -> Result<i64, EngineError> {
    let config = operator_config(node)?;
    config.get(key).and_then(Value::as_i64).ok_or_else(|| {
        EngineError::new(
            "invalid_operator_config",
            format!("operator config requires integer '{key}'"),
        )
    })
}

fn window_config(node: &CompiledNode) -> Result<(Vec<String>, i64, i64), EngineError> {
    Ok((
        config_fields(node, "groupBy")?,
        config_integer(node, "sizeMs")?,
        config_integer(node, "allowedLatenessMs")?,
    ))
}

fn integer_field(row: &Map<String, Value>, field: &str) -> Result<i64, EngineError> {
    let Some(value) = row.get(field) else {
        return Err(invalid_record(format!("record is missing field '{field}'")));
    };
    value
        .as_i64()
        .ok_or_else(|| invalid_record(format!("field '{field}' must be a signed 64-bit integer")))
}

fn group_key(row: &Map<String, Value>, fields: &[String]) -> Result<Value, EngineError> {
    let mut values = Vec::with_capacity(fields.len());
    for field in fields {
        let Some(value) = row.get(field) else {
            return Err(invalid_record(format!(
                "record is missing group field '{field}'"
            )));
        };
        values.push(value.clone());
    }
    Ok(Value::Array(values))
}

fn accumulate_sum(
    deltas: &mut BTreeMap<Vec<u8>, (Value, i64)>,
    group_by: &[String],
    value_field: &str,
    row: &Map<String, Value>,
    sign: i64,
) -> Result<(), EngineError> {
    let key = group_key(row, group_by)?;
    let encoded = canonical_key(&key)?;
    let value = integer_field(row, value_field)?;
    let delta = value.checked_mul(sign).ok_or_else(|| {
        EngineError::new(
            "numeric_overflow",
            "record value overflows signed 64-bit sum",
        )
    })?;
    let entry = deltas.entry(encoded).or_insert_with(|| (key, 0));
    entry.1 = entry.1.checked_add(delta).ok_or_else(|| {
        EngineError::new(
            "numeric_overflow",
            "group delta overflows signed 64-bit sum",
        )
    })?;
    Ok(())
}

fn sum_row(group_by: &[String], key: &Value, sum: i64) -> Result<Value, EngineError> {
    let Value::Array(values) = key else {
        return Err(EngineError::new(
            "invalid_state",
            "sum key must be an array",
        ));
    };
    if values.len() != group_by.len() {
        return Err(EngineError::new(
            "invalid_state",
            "sum key width does not match groupBy",
        ));
    }
    let mut row = Map::new();
    for (field, value) in group_by.iter().zip(values) {
        row.insert(field.clone(), value.clone());
    }
    row.insert("sum".to_owned(), json!(sum));
    Ok(Value::Object(row))
}

/// Apply one append or retract record to the keyed sums. Returns the retract
/// envelopes to emit, ordered by the canonical encoding of the group key.
fn keyed_sum_step(
    state: &mut StateStore,
    node: &CompiledNode,
    input_mode: ChangeMode,
    record: &Value,
) -> Result<Vec<Value>, EngineError> {
    let group_by = config_fields(node, "groupBy")?;
    let value_field = config_string(node, "value")?;
    let mut deltas: BTreeMap<Vec<u8>, (Value, i64)> = BTreeMap::new();
    match input_mode {
        ChangeMode::Append => {
            let Some(row) = record.as_object() else {
                return Err(invalid_record("append records must be JSON objects"));
            };
            accumulate_sum(&mut deltas, &group_by, &value_field, row, 1)?;
        }
        ChangeMode::Retract => {
            let (before, after) = validate_retract_record(record)?;
            if let Some(before) = before {
                accumulate_sum(&mut deltas, &group_by, &value_field, before, -1)?;
            }
            if let Some(after) = after {
                accumulate_sum(&mut deltas, &group_by, &value_field, after, 1)?;
            }
        }
        ChangeMode::Upsert => {
            return Err(invalid_record(
                "keyed-sum cannot withdraw upsert changes without before images",
            ));
        }
    }
    let mut outputs = Vec::new();
    for (_, (key, delta)) in deltas {
        if delta == 0 {
            continue;
        }
        let current = state.keyed_get(&node.state_id, &key, "sum")?;
        let old = match &current {
            None => 0,
            Some(value) => value.as_i64().ok_or_else(|| {
                EngineError::new(
                    "invalid_state",
                    "keyed sum state must be a signed 64-bit integer",
                )
            })?,
        };
        let new = old.checked_add(delta).ok_or_else(|| {
            EngineError::new(
                "numeric_overflow",
                "keyed sum overflows signed 64-bit integer",
            )
        })?;
        state.keyed_put(&node.state_id, &key, "sum", json!(new))?;
        let before = match &current {
            Some(_) => Some(sum_row(&group_by, &key, old)?),
            None => None,
        };
        let after = sum_row(&group_by, &key, new)?;
        outputs.push(json!({"before": before, "after": after}));
    }
    Ok(outputs)
}

fn window_step(
    state: &mut StateStore,
    node: &CompiledNode,
    record: &Value,
) -> Result<WindowStep, EngineError> {
    let (group_by, size_ms, lateness_ms) = window_config(node)?;
    let value_field = config_string(node, "value")?;
    let time_field = config_string(node, "time")?;
    let Some(row) = record.as_object() else {
        return Err(invalid_record("window input records must be JSON objects"));
    };
    let key = group_key(row, &group_by)?;
    let amount = integer_field(row, &value_field)?;
    let event_time = integer_field(row, &time_field)?;
    let start = event_time
        .div_euclid(size_ms)
        .checked_mul(size_ms)
        .ok_or_else(|| invalid_record("event time is outside the supported window range"))?;
    let end = start
        .checked_add(size_ms)
        .ok_or_else(|| invalid_record("event time is outside the supported window range"))?;
    let timer_at = end
        .checked_add(lateness_ms)
        .ok_or_else(|| invalid_record("event time is outside the supported window range"))?;
    if let Some(watermark) = state.watermark()
        && watermark >= timer_at
    {
        return Ok(WindowStep::Late);
    }
    let window_key = start.to_string();
    let current = state.keyed_map_get(&node.state_id, &key, "window_sum", &window_key)?;
    let old = match current {
        None => 0,
        Some(value) => value.as_i64().ok_or_else(|| {
            EngineError::new(
                "invalid_state",
                "window sum state must be a signed 64-bit integer",
            )
        })?,
    };
    let new = old.checked_add(amount).ok_or_else(|| {
        EngineError::new(
            "numeric_overflow",
            "window sum overflows signed 64-bit integer",
        )
    })?;
    state.keyed_map_put(&node.state_id, &key, "window_sum", &window_key, json!(new))?;
    state.register_event_timer(&node.state_id, &key, timer_at)?;
    Ok(WindowStep::Buffered)
}

// ---------------------------------------------------------------------------
// Join operators and event-time retention
// ---------------------------------------------------------------------------

fn optional_config_fields(
    node: &CompiledNode,
    key: &str,
) -> Result<Option<Vec<String>>, EngineError> {
    let config = operator_config(node)?;
    match config.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Array(_)) => Ok(Some(config_fields(node, key)?)),
        Some(_) => Err(EngineError::new(
            "invalid_operator_config",
            format!("operator config '{key}' must be an array of field names"),
        )),
    }
}

fn optional_config_string(node: &CompiledNode, key: &str) -> Result<Option<String>, EngineError> {
    let config = operator_config(node)?;
    match config.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) => Ok(Some(text.clone())),
        Some(_) => Err(EngineError::new(
            "invalid_operator_config",
            format!("operator config '{key}' must be a string"),
        )),
    }
}

fn optional_config_integer(node: &CompiledNode, key: &str) -> Result<Option<i64>, EngineError> {
    let config = operator_config(node)?;
    match config.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => value.as_i64().map(Some).ok_or_else(|| {
            EngineError::new(
                "invalid_operator_config",
                format!("operator config '{key}' must be an integer"),
            )
        }),
    }
}

/// Project the configured key fields out of one row. Missing fields are
/// explicit record errors instead of being treated as null keys.
fn join_key_values(row: &Map<String, Value>, fields: &[String]) -> Result<Value, EngineError> {
    let mut values = Vec::with_capacity(fields.len());
    for field in fields {
        let Some(value) = row.get(field) else {
            return Err(invalid_record(format!(
                "record is missing join key field '{field}'"
            )));
        };
        values.push(value.clone());
    }
    Ok(Value::Array(values))
}

fn replace_operator_list(
    state: &mut StateStore,
    state_id: &str,
    name: &str,
    items: Vec<Value>,
) -> Result<(), EngineError> {
    state.operator_list_clear(state_id, name)?;
    for item in items {
        state.operator_list_add(state_id, name, item)?;
    }
    Ok(())
}

/// Apply one append record to an interval join. The new record is matched
/// against the opposite buffer in arrival order; matched pairs are emitted in
/// that same order. A record whose event time is older than the retention
/// window goes to the observable late output and never touches join state.
fn interval_join_step(
    state: &mut StateStore,
    node: &CompiledNode,
    from: &str,
    record: &Value,
) -> Result<JoinOutcome, EngineError> {
    let left_input = config_string(node, "leftInput")?;
    let right_input = config_string(node, "rightInput")?;
    let left_key = config_fields(node, "leftKey")?;
    let right_key = config_fields(node, "rightKey")?;
    let left_time = config_string(node, "leftTime")?;
    let right_time = config_string(node, "rightTime")?;
    let bound_ms = config_integer(node, "boundMs")?;
    let lateness_ms = config_integer(node, "allowedLatenessMs")?;
    let is_left = if from == left_input {
        true
    } else if from == right_input {
        false
    } else {
        return Err(EngineError::new(
            "invalid_plan",
            format!(
                "join node '{}' received input from '{from}', which is neither leftInput nor rightInput",
                node.id
            ),
        ));
    };
    let (own_key, other_key, own_time, own_buffer, other_buffer) = if is_left {
        (&left_key, &right_key, &left_time, "left_rows", "right_rows")
    } else {
        (
            &right_key,
            &left_key,
            &right_time,
            "right_rows",
            "left_rows",
        )
    };
    let Some(row) = record.as_object() else {
        return Err(invalid_record(
            "interval-join input records must be JSON objects",
        ));
    };
    let key_values = join_key_values(row, own_key)?;
    let event_time = integer_field(row, own_time)?;
    let expiry = event_time
        .checked_add(bound_ms)
        .and_then(|value| value.checked_add(lateness_ms))
        .ok_or_else(|| invalid_record("event time is outside the supported join range"))?;
    if let Some(watermark) = state.watermark()
        && watermark > expiry
    {
        return Ok(JoinOutcome::Late);
    }
    let mut outputs = Vec::new();
    for entry in state.operator_list(&node.state_id, other_buffer)? {
        let Some(stored) = entry.as_object() else {
            return Err(EngineError::new(
                "invalid_state",
                "interval-join buffer entry must be an object",
            ));
        };
        let other_time = stored.get("time").and_then(Value::as_i64).ok_or_else(|| {
            EngineError::new(
                "invalid_state",
                "interval-join buffer entry requires integer 'time'",
            )
        })?;
        let Some(other_row) = stored.get("row").and_then(Value::as_object) else {
            return Err(EngineError::new(
                "invalid_state",
                "interval-join buffer entry requires object 'row'",
            ));
        };
        if join_key_values(other_row, other_key)? != key_values {
            continue;
        }
        let distance = (i128::from(event_time) - i128::from(other_time)).abs();
        if distance > i128::from(bound_ms) {
            continue;
        }
        outputs.push(if is_left {
            json!({"left": record.clone(), "right": Value::Object(other_row.clone())})
        } else {
            json!({"left": Value::Object(other_row.clone()), "right": record.clone()})
        });
    }
    state.operator_list_add(
        &node.state_id,
        own_buffer,
        json!({"row": record.clone(), "time": event_time}),
    )?;
    Ok(JoinOutcome::Outputs(outputs))
}

/// Remove buffered interval-join rows whose matching window has fully closed:
/// a row with event time `t` can no longer produce a new pair once the
/// watermark is greater than `t + boundMs + allowedLatenessMs`.
fn prune_interval_join(
    state: &mut StateStore,
    node: &CompiledNode,
    watermark: i64,
) -> Result<(), EngineError> {
    let bound_ms = config_integer(node, "boundMs")?;
    let lateness_ms = config_integer(node, "allowedLatenessMs")?;
    for name in ["left_rows", "right_rows"] {
        let entries = state.operator_list(&node.state_id, name)?.to_vec();
        let original_len = entries.len();
        let mut kept = Vec::with_capacity(original_len);
        for entry in entries {
            let Some(stored) = entry.as_object() else {
                return Err(EngineError::new(
                    "invalid_state",
                    "interval-join buffer entry must be an object",
                ));
            };
            let event_time = stored.get("time").and_then(Value::as_i64).ok_or_else(|| {
                EngineError::new(
                    "invalid_state",
                    "interval-join buffer entry requires integer 'time'",
                )
            })?;
            let expiry = event_time
                .checked_add(bound_ms)
                .and_then(|value| value.checked_add(lateness_ms))
                .ok_or_else(|| {
                    EngineError::new(
                        "invalid_state",
                        "interval-join buffer event time is outside the supported range",
                    )
                })?;
            if watermark <= expiry {
                kept.push(entry);
            }
        }
        if kept.len() != original_len {
            replace_operator_list(state, &node.state_id, name, kept)?;
        }
    }
    Ok(())
}

fn project_row(row: &Map<String, Value>, fields: Option<&[String]>) -> Result<Value, EngineError> {
    let Some(fields) = fields else {
        return Ok(Value::Object(row.clone()));
    };
    let mut projected = Map::new();
    for field in fields {
        let Some(value) = row.get(field) else {
            return Err(invalid_record(format!(
                "record is missing projected field '{field}'"
            )));
        };
        projected.insert(field.clone(), value.clone());
    }
    Ok(Value::Object(projected))
}

fn lookup_entry_expired(
    time: i64,
    ttl_ms: i64,
    watermark: Option<i64>,
) -> Result<bool, EngineError> {
    let expiry = time
        .checked_add(ttl_ms)
        .ok_or_else(|| invalid_record("lookup event time is outside the supported TTL range"))?;
    Ok(watermark.is_some_and(|watermark| expiry < watermark))
}

fn lookup_remove(
    state: &mut StateStore,
    node: &CompiledNode,
    key: &Value,
) -> Result<(), EngineError> {
    let entries = state.operator_list(&node.state_id, "entries")?.to_vec();
    let original_len = entries.len();
    let mut kept = Vec::with_capacity(original_len);
    for entry in entries {
        let Some(stored) = entry.as_object() else {
            return Err(EngineError::new(
                "invalid_state",
                "lookup-join entry must be an object",
            ));
        };
        if stored.get("key") == Some(key) {
            continue;
        }
        kept.push(entry);
    }
    if kept.len() != original_len {
        replace_operator_list(state, &node.state_id, "entries", kept)?;
    }
    Ok(())
}

/// Insert or update one lookup entry. An entry whose event time is already
/// expired at the current watermark is removed/not stored: the resulting
/// lookup state contains only live entries.
fn lookup_put(
    state: &mut StateStore,
    node: &CompiledNode,
    key: Value,
    row: Map<String, Value>,
    time: Option<i64>,
    ttl_ms: Option<i64>,
) -> Result<(), EngineError> {
    if let (Some(time), Some(ttl_ms)) = (time, ttl_ms)
        && lookup_entry_expired(time, ttl_ms, state.watermark())?
    {
        return lookup_remove(state, node, &key);
    }
    let entry = match time {
        Some(time) => json!({"key": key, "row": Value::Object(row), "time": time}),
        None => json!({"key": key, "row": Value::Object(row)}),
    };
    let entries = state.operator_list(&node.state_id, "entries")?;
    let position = entries
        .iter()
        .position(|item| item.as_object().and_then(|stored| stored.get("key")) == Some(&key));
    match position {
        Some(index) => {
            state.operator_list_update(&node.state_id, "entries", index, entry)?;
        }
        None => {
            state.operator_list_add(&node.state_id, "entries", entry)?;
        }
    }
    Ok(())
}

fn lookup_upsert_step(
    state: &mut StateStore,
    node: &CompiledNode,
    record: &Value,
    right_key: &[String],
    right_time: Option<&str>,
    ttl_ms: Option<i64>,
) -> Result<(), EngineError> {
    validate_upsert_record(record)?;
    let object = record.as_object().expect("validated upsert object");
    let op = object
        .get("op")
        .and_then(Value::as_str)
        .expect("validated upsert op");
    let key_object = object
        .get("key")
        .and_then(Value::as_object)
        .ok_or_else(|| invalid_record("upsert change requires a key object"))?;
    let key = join_key_values(key_object, right_key)?;
    if op == "delete" {
        return lookup_remove(state, node, &key);
    }
    let after = object
        .get("after")
        .and_then(Value::as_object)
        .ok_or_else(|| invalid_record("upsert insert/update change requires an after image"))?;
    if join_key_values(after, right_key)? != key {
        return Err(invalid_record(
            "upsert after image key fields do not match the change key",
        ));
    }
    let event_time = match right_time {
        Some(field) => Some(integer_field(after, field)?),
        None => None,
    };
    lookup_put(state, node, key, after.clone(), event_time, ttl_ms)
}

fn lookup_retract_step(
    state: &mut StateStore,
    node: &CompiledNode,
    record: &Value,
    right_key: &[String],
    right_time: Option<&str>,
    ttl_ms: Option<i64>,
) -> Result<(), EngineError> {
    let (before, after) = validate_retract_record(record)?;
    if let Some(before) = before {
        let key = join_key_values(before, right_key)?;
        lookup_remove(state, node, &key)?;
    }
    if let Some(after) = after {
        let key = join_key_values(after, right_key)?;
        let event_time = match right_time {
            Some(field) => Some(integer_field(after, field)?),
            None => None,
        };
        lookup_put(state, node, key, after.clone(), event_time, ttl_ms)?;
    }
    Ok(())
}

/// Apply one lookup-join input record. Main inputs emit at most one joined row;
/// lookup changelog inputs only update the TTL-managed lookup state and never
/// rewrite previously emitted rows (no retroactive correction).
fn lookup_join_step(
    state: &mut StateStore,
    node: &CompiledNode,
    from: &str,
    input_mode: ChangeMode,
    record: &Value,
    resolver: &mut Lookup<'_>,
) -> Result<JoinOutcome, EngineError> {
    let left_input = config_string(node, "leftInput")?;
    let right_input = config_string(node, "rightInput")?;
    let left_key = config_fields(node, "leftKey")?;
    let right_key = config_fields(node, "rightKey")?;
    let right_time = optional_config_string(node, "rightTime")?;
    let ttl_ms = optional_config_integer(node, "ttlMs")?;
    if ttl_ms.is_some() != right_time.is_some() {
        return Err(EngineError::new(
            "invalid_operator_config",
            "lookup-join ttlMs and rightTime must be configured together",
        ));
    }
    let on_miss = config_string(node, "onMiss")?;
    let left_fields = optional_config_fields(node, "leftFields")?;
    let right_fields = optional_config_fields(node, "rightFields")?;
    if from == left_input {
        let Some(row) = record.as_object() else {
            return Err(invalid_record(
                "lookup-join main input records must be JSON objects",
            ));
        };
        let key = join_key_values(row, &left_key)?;
        let mut hit: Option<Map<String, Value>> = None;
        for entry in state.operator_list(&node.state_id, "entries")? {
            let Some(stored) = entry.as_object() else {
                return Err(EngineError::new(
                    "invalid_state",
                    "lookup-join entry must be an object",
                ));
            };
            if stored.get("key") != Some(&key) {
                continue;
            }
            let event_time = stored.get("time").and_then(Value::as_i64);
            if let (Some(event_time), Some(ttl_ms)) = (event_time, ttl_ms)
                && lookup_entry_expired(event_time, ttl_ms, state.watermark())?
            {
                break;
            }
            let Some(lookup_row) = stored.get("row").and_then(Value::as_object) else {
                return Err(EngineError::new(
                    "invalid_state",
                    "lookup-join entry requires object 'row'",
                ));
            };
            hit = Some(lookup_row.clone());
            break;
        }
        let main = project_row(row, left_fields.as_deref())?;
        if hit.is_none()
            && let Some(profile) = node.config["lookupProfile"].as_str()
        {
            let columns = key
                .as_array()
                .ok_or_else(|| invalid_record("invalid join key"))?;
            let query = Value::Object(
                right_key
                    .iter()
                    .cloned()
                    .zip(columns.iter().cloned())
                    .collect(),
            );
            if let Some(value) = resolver(profile, &query)? {
                let row = value
                    .as_object()
                    .ok_or_else(|| invalid_record("lookup returned an invalid row"))?;
                if join_key_values(row, &right_key)? != key {
                    return Err(invalid_record("lookup returned a different key"));
                }
                let time = right_time
                    .as_deref()
                    .map(|field| integer_field(row, field))
                    .transpose()?;
                // A current DB hit is visible to this record. Expired rows must
                // not survive in the cache or be read from a restored snapshot.
                project_row(row, right_fields.as_deref())?;
                lookup_put(state, node, key, row.clone(), time, ttl_ms)?;
                hit = Some(row.clone());
            }
        }
        let lookup = match hit {
            Some(lookup_row) => project_row(&lookup_row, right_fields.as_deref())?,
            None if on_miss == "skip" => return Ok(JoinOutcome::Outputs(Vec::new())),
            None => Value::Null,
        };
        Ok(JoinOutcome::Outputs(vec![
            json!({"main": main, "lookup": lookup}),
        ]))
    } else if from == right_input {
        match input_mode {
            ChangeMode::Upsert => {
                lookup_upsert_step(
                    state,
                    node,
                    record,
                    &right_key,
                    right_time.as_deref(),
                    ttl_ms,
                )?;
            }
            ChangeMode::Retract => {
                lookup_retract_step(
                    state,
                    node,
                    record,
                    &right_key,
                    right_time.as_deref(),
                    ttl_ms,
                )?;
            }
            ChangeMode::Append => {
                return Err(EngineError::new(
                    "invalid_plan",
                    "lookup-join lookup input must carry upsert or retract changes",
                ));
            }
        }
        Ok(JoinOutcome::Outputs(Vec::new()))
    } else {
        Err(EngineError::new(
            "invalid_plan",
            format!(
                "join node '{}' received input from '{from}', which is neither leftInput nor rightInput",
                node.id
            ),
        ))
    }
}

/// Remove lookup entries whose TTL elapsed before the new watermark. A lookup
/// entry with event time `t` and TTL `d` is live while `t + d >= watermark`.
fn prune_lookup_join(
    state: &mut StateStore,
    node: &CompiledNode,
    watermark: i64,
) -> Result<(), EngineError> {
    let Some(ttl_ms) = optional_config_integer(node, "ttlMs")? else {
        // Without a TTL the lookup table is only changed by changelog input.
        return Ok(());
    };
    let entries = state.operator_list(&node.state_id, "entries")?.to_vec();
    let original_len = entries.len();
    let mut kept = Vec::with_capacity(original_len);
    for entry in entries {
        let Some(stored) = entry.as_object() else {
            return Err(EngineError::new(
                "invalid_state",
                "lookup-join entry must be an object",
            ));
        };
        let event_time = stored.get("time").and_then(Value::as_i64).ok_or_else(|| {
            EngineError::new("invalid_state", "lookup-join entry requires integer 'time'")
        })?;
        let expiry = event_time.checked_add(ttl_ms).ok_or_else(|| {
            EngineError::new(
                "invalid_state",
                "lookup-join entry event time is outside the supported TTL range",
            )
        })?;
        if watermark <= expiry {
            kept.push(entry);
        }
    }
    if kept.len() != original_len {
        replace_operator_list(state, &node.state_id, "entries", kept)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
