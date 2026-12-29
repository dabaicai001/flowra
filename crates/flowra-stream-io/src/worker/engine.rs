use super::*;
use flowra::plan::{
    ChangeMode, CompiledNode,
    key::{ShardingSpec, assign_key},
    rescale::rescale,
    state::{StateStore, UnitScope},
    stream::{Lookup, ReferenceRunner},
};

fn err(e: EngineError) -> &'static str {
    e.code
}
fn operator(plan: &CompiledPlan) -> Result<&CompiledNode> {
    plan.nodes
        .iter()
        .find(|n| n.stateful)
        .ok_or("unsupported_stream_plan")
}
fn key(row: &Value, fields: &Value) -> Result<Value> {
    let fields = fields.as_array().ok_or("missing_key_fields")?;
    fields
        .iter()
        .map(|f| {
            row.get(f.as_str().ok_or("invalid_key")?)
                .cloned()
                .ok_or("missing_stream_key")
        })
        .collect::<Result<Vec<_>>>()
        .map(Value::Array)
}
pub fn layout(units: u8) -> ShardingSpec {
    ShardingSpec {
        units,
        ..ShardingSpec::default_spec()
    }
}
pub fn empty(units: u8) -> Result<Vec<Value>> {
    layout(units).check().map_err(err)?;
    (0..units)
        .map(|unit| {
            StateStore::scoped(layout(units), unit)
                .map(|s| s.snapshot())
                .map_err(err)
        })
        .collect()
}

// Keyed entries and timers go through F21. Join lists have their own layout:
// every row for the same join key must stay in arrival order on a single unit.
pub fn migrate(plan: &CompiledPlan, snapshots: &[Value], units: u8) -> Result<Vec<Value>> {
    let old = layout(u8::try_from(snapshots.len()).map_err(|_| "invalid_layout")?);
    let target = layout(units);
    target.check().map_err(err)?;
    let node = operator(plan)?;
    let mut stores = Vec::new();
    let mut entries = Vec::new();
    for (unit, snapshot) in snapshots.iter().enumerate() {
        let scope = UnitScope::new(old.clone(), unit as u8).map_err(err)?;
        let mut state = StateStore::restore_scoped(snapshot, &scope).map_err(err)?;
        let names: &[(&str, &str)] = match node.operator.as_ref().map(|o| o.id.as_str()) {
            Some("flowra.lookup-join") => &[("entries", "rightKey")],
            Some("flowra.interval-join") => &[("left_rows", "leftKey"), ("right_rows", "rightKey")],
            _ => &[],
        };
        for &(name, fields) in names {
            for item in state.operator_list(&node.state_id, name).map_err(err)? {
                let k = key(&item["row"], &node.config[fields])?;
                if assign_key(&k, &old).map_err(err)?.1 != unit as u8
                    || (name == "entries" && item["key"] != k)
                {
                    return Err("misrouted_join_state");
                }
                let destination = assign_key(&k, &target).map_err(err)?.1;
                entries.push((destination, name, item.clone()));
            }
            state
                .operator_list_clear(&node.state_id, name)
                .map_err(err)?;
        }
        stores.push(state);
    }
    let mut scaled = rescale(&stores, &target).map_err(err)?;
    for (unit, name, item) in entries {
        scaled[unit as usize]
            .operator_list_add(&node.state_id, name, item)
            .map_err(err)?;
    }
    Ok(scaled.iter().map(StateStore::snapshot).collect())
}

// A single ordered log can multiplex logical inputs and explicit watermarks.
// PostgreSQL rows are mapped from their real before/after images. Kafka uses
// the same event contract inside the message value, never a silent tombstone.
fn decode(source: &Value, mode: &str, main: &str, retract: bool) -> Result<Value> {
    let event = &source["event"];
    if mode == "kafka" {
        let raw = STANDARD
            .decode(
                event["valueBase64"]
                    .as_str()
                    .ok_or("kafka_value_required")?,
            )
            .map_err(|_| "invalid_kafka_event")?;
        let mut message: Value = serde_json::from_slice(&raw).map_err(|_| "invalid_kafka_event")?;
        if message.get("version").is_some() {
            if message["version"] != 1
                || !retract
                || message["input"] != main
                || !message["eventId"].is_string()
                || !message["key"].is_object()
                || !matches!(
                    (
                        message["op"].as_str(),
                        message["record"]["before"].is_object(),
                        message["record"]["after"].is_object()
                    ),
                    (Some("r" | "c"), false, true)
                        | (Some("u"), true, true)
                        | (Some("d"), true, false)
                )
            {
                return Err("invalid_kafka_event");
            }
            return Ok(json!({"input":main,"record":message["record"].take()}));
        }
        return Ok(message);
    }
    let change = matches!(event["op"].as_str(), Some("UPDATE" | "DELETE"));
    if !change && !matches!(event["op"].as_str(), Some("SNAPSHOT" | "INSERT")) {
        return Err("invalid_cdc_event");
    }
    if mode == "envelope" {
        if change {
            return Err("append_input_changed");
        }
        return event["after"]
            .get("message")
            .cloned()
            .ok_or("missing_message");
    }
    if retract {
        return Ok(
            json!({"input":main,"record":{"before":event["before"],"after":event["after"]}}),
        );
    }
    if change {
        return Err("append_input_changed");
    }
    Ok(json!({"input":main,"record":event["after"]}))
}

pub fn process(
    plan: &CompiledPlan,
    scope: UnitScope,
    snapshot: &Value,
    page: &[Value],
    mode: &str,
    lookup: &mut Lookup<'_>,
) -> Result<Value> {
    let op = operator(plan)?;
    let c = &op.config;
    let main = c["leftInput"]
        .as_str()
        .or_else(|| {
            plan.edges
                .iter()
                .find(|e| e.to == op.id)
                .map(|e| e.from.as_str())
        })
        .ok_or("invalid_plan")?;
    let mut runner = ReferenceRunner::restore(plan, snapshot).map_err(err)?;
    if runner.state().scope() != Some(&scope) {
        return Err("invalid_scope");
    }
    let owns = |row: &Value, fields: &Value| -> Result<bool> {
        Ok(assign_key(&key(row, fields)?, &scope.sharding)
            .map_err(err)?
            .1
            == scope.unit)
    };
    let mut events = Vec::new();
    let mut emitted = 0;
    let mut late = 0;
    for source in page {
        let retract = plan
            .nodes
            .iter()
            .any(|n| n.id == main && n.produces == Some(ChangeMode::Retract));
        let event = decode(source, mode, main, retract)?;
        let obj = event.as_object().ok_or("invalid_stream_event")?;
        if let Some(w) = obj.get("watermark") {
            if obj.len() != 1 {
                return Err("invalid_stream_event");
            }
            runner
                .advance_watermark(w.as_i64().ok_or("invalid_watermark")?)
                .map_err(err)?;
        } else {
            let input = event["input"].as_str().ok_or("missing_input")?;
            let node = plan
                .nodes
                .iter()
                .find(|n| {
                    n.id == input
                        && n.operator
                            .as_ref()
                            .is_some_and(|o| o.id == "flowra.change-input")
                })
                .ok_or("unknown_input")?;
            let fields = if c.get("groupBy").is_some() {
                &c["groupBy"]
            } else if input == main {
                &c["leftKey"]
            } else {
                &c["rightKey"]
            };
            let mut row = event["record"].clone();
            if obj.len() != 2 || !row.is_object() {
                return Err("invalid_stream_event");
            }
            match node.produces.ok_or("unknown_input")? {
                ChangeMode::Retract => {
                    if row["before"].is_null() && row["after"].is_null() {
                        return Err("invalid_retract");
                    }
                    // Split only when ownership changes. Both halves are published
                    // at the same atomic page boundary.
                    for image in ["before", "after"] {
                        if !row[image].is_null() && !owns(&row[image], fields)? {
                            row[image] = Value::Null;
                        }
                    }
                    if row["before"].is_null() && row["after"].is_null() {
                        continue;
                    }
                }
                ChangeMode::Upsert => {
                    if !owns(&row["key"], fields)? {
                        continue;
                    }
                }
                ChangeMode::Append => {
                    if !owns(&row, fields)? {
                        continue;
                    }
                }
            }
            runner
                .feed_with_lookup(input, &[row], lookup)
                .map_err(err)?;
        }
        for (port, records, start) in [
            ("output", runner.outputs().get("output"), &mut emitted),
            ("late", runner.late().get(&op.id), &mut late),
        ] {
            if let Some(rows) = records {
                for record in &rows[*start..] {
                    events.push(json!({"sourceSeq":source["seq"],"port":port,"record":record}));
                    if events.len() > 500 {
                        return Err("output_capacity");
                    }
                }
                *start = rows.len();
            }
        }
    }
    Ok(json!({"state":runner.state_snapshot(),"events":events}))
}
