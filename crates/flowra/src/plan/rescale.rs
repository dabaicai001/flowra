//! Deterministic keyed-state, timer and watermark migration between sharding layouts.
//!
//! [`rescale`] takes the state of a completed old layout — one scoped
//! [`StateStore`] per old unit, or legacy unscoped store(s) treated as a
//! single-shard layout — and returns fresh stores for `target`. It is a pure
//! in-memory library function: it never drains workers, reads or writes shared
//! storage or schedules units. Callers must quiesce the old units at one
//! consistent checkpoint boundary and take their snapshots there.
//!
//! Migration is deliberately strict:
//!
//! * keyed values, keyed lists, keyed maps and event-time timers are routed by
//!   [`key_group_for`] and [`ShardingSpec::unit_for_key_group`] under `target`;
//! * every source must report the same watermark, which each target unit
//!   inherits;
//! * the same keyed entry (or the same timer) in two sources is an error, never
//!   a silent overwrite or a dropped copy;
//! * non-empty operator lists are rejected with `unscalable_operator_state`
//!   because operator state (interval/lookup join buffers) is not keyed and
//!   needs a dedicated migration;
//! * target snapshots are rebuilt and validated through
//!   [`StateStore::restore_scoped`], so scope ownership and state bounds are
//!   checked again rather than trusted.
//!
//! Timer ordering. A single unscoped source keeps its `(timestamp, seq)` firing
//! order exactly. When several stores are merged there is no shared global
//! registration counter: each scoped store only numbers its own timers. The
//! migration therefore defines the canonical merge order as
//! `(timestamp, old seq, canonical source order, stateId, canonical key)`.
//! Scoped sources are ordered by unit and legacy unscoped shards by snapshot
//! digest, so the result does not depend on the argument order. All timers are
//! renumbered densely `0..N` in that order across all target units and every
//! target store receives `nextTimerSeq = N`. Consequently the relative firing
//! order of timers inside each source is preserved, merged sequences are
//! globally unique, and a timer registered after migration gets a sequence at
//! least `N` and therefore fires after every migrated timer with the same
//! timestamp. Renumbering also applies to a no-op rescale, so timer `seq` and
//! `nextTimerSeq` values are not guaranteed to stay byte-identical even when
//! the state set and firing order are unchanged.

use super::EngineError;
use super::key::{ShardingSpec, canonical_key, key_group_for};
use super::state::{MAX_STATE_ENTRIES, MAX_STATE_TIMERS, STATE_ENCODING, StateStore, UnitScope};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

const KIND_KEYED_VALUE: u8 = 0;
const KIND_KEYED_LIST: u8 = 1;
const KIND_KEYED_MAP: u8 = 2;

/// Migrate source state stores onto `target`.
///
/// `sources` is either the complete set of scoped stores for one old sharding
/// layout (one store per old unit, units `0..old.units` each exactly once) or
/// one or more unscoped stores kept for a single-shard / legacy layout. The
/// source stores are only read; they are never modified. The returned vector
/// has exactly `target.units` entries, ordered by target unit, and each entry
/// is scoped to that unit.
///
/// Errors are `EngineError` values with stable codes: `missing_source_states`,
/// `source_scope_mismatch`, `duplicate_source_unit`, `missing_source_unit`,
/// `watermark_mismatch`, `unscalable_operator_state`, `duplicate_state`,
/// `duplicate_timer`, `state_limit_exceeded`, plus `ShardingSpec::check` codes
/// for an invalid target and snapshot validation codes from
/// `StateStore::restore`. On any error no target store is returned and the
/// sources stay untouched.
pub fn rescale(
    sources: &[StateStore],
    target: &ShardingSpec,
) -> Result<Vec<StateStore>, EngineError> {
    let snapshots: Vec<Value> = sources.iter().map(StateStore::snapshot).collect();
    rescale_snapshots(&snapshots, target)
}

/// Snapshot-level entry point for [`rescale`].
///
/// Each snapshot is first decoded with the strict [`StateStore::restore`], so
/// unknown encodings, unknown or missing fields, duplicate entries, invalid
/// keys, out-of-scope keys, oversized values, timers at or before the
/// watermark and bad timer sequences are rejected instead of repaired. The
/// input values are not modified.
pub fn rescale_snapshots(
    snapshots: &[Value],
    target: &ShardingSpec,
) -> Result<Vec<StateStore>, EngineError> {
    target.check()?;
    if snapshots.is_empty() {
        return Err(EngineError::new(
            "missing_source_states",
            "rescale requires at least one source state snapshot",
        ));
    }
    let mut decoded = Vec::with_capacity(snapshots.len());
    for (index, snapshot) in snapshots.iter().enumerate() {
        let restored = StateStore::restore(snapshot).map_err(|error| {
            EngineError::new(
                error.code,
                format!("source snapshot {index} is invalid: {}", error.message),
            )
        })?;
        let digest = restored.snapshot_digest();
        let parsed: SourceSnapshot = serde_json::from_value(restored.snapshot()).map_err(|_| {
            EngineError::new(
                "invalid_snapshot",
                format!("source snapshot {index} does not match {STATE_ENCODING}"),
            )
        })?;
        decoded.push(DecodedSource {
            index,
            digest,
            snapshot: parsed,
        });
    }
    let sources = canonical_sources(decoded)?;
    let watermark = common_watermark(&sources)?;
    reject_operator_lists(&sources)?;
    build_target_stores(&sources, target, watermark)
}

/// Snapshot fields consumed during migration. The full snapshot was already
/// validated by `StateStore::restore` before this view is decoded.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SourceSnapshot {
    scope: Option<UnitScope>,
    watermark: Option<i64>,
    keyed_values: Vec<KeyedValueSnapshot>,
    keyed_lists: Vec<KeyedListSnapshot>,
    keyed_maps: Vec<KeyedMapSnapshot>,
    operator_lists: Vec<OperatorListSnapshot>,
    timers: Vec<TimerSnapshot>,
}

/// Canonical `flowra-state@1` snapshot rebuilt for one target unit.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct TargetSnapshot {
    encoding: &'static str,
    scope: UnitScope,
    watermark: Option<i64>,
    next_timer_seq: u64,
    keyed_values: Vec<KeyedValueSnapshot>,
    keyed_lists: Vec<KeyedListSnapshot>,
    keyed_maps: Vec<KeyedMapSnapshot>,
    operator_lists: Vec<OperatorListSnapshot>,
    timers: Vec<TimerSnapshot>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct KeyedValueSnapshot {
    state_id: String,
    key: Value,
    name: String,
    value: Value,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct KeyedListSnapshot {
    state_id: String,
    key: Value,
    name: String,
    values: Vec<Value>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct KeyedMapSnapshot {
    state_id: String,
    key: Value,
    name: String,
    entries: Vec<KeyedMapEntrySnapshot>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct KeyedMapEntrySnapshot {
    map_key: String,
    value: Value,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct OperatorListSnapshot {
    state_id: String,
    name: String,
    values: Vec<Value>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct TimerSnapshot {
    state_id: String,
    key: Value,
    timestamp_ms: i64,
    seq: u64,
}

struct DecodedSource {
    index: usize,
    digest: String,
    snapshot: SourceSnapshot,
}

struct SourceShard {
    label: String,
    snapshot: SourceSnapshot,
}

struct TargetUnit {
    keyed_values: Vec<KeyedValueSnapshot>,
    keyed_lists: Vec<KeyedListSnapshot>,
    keyed_maps: Vec<KeyedMapSnapshot>,
    timers: Vec<TimerSnapshot>,
}

impl TargetUnit {
    fn new() -> Self {
        Self {
            keyed_values: Vec::new(),
            keyed_lists: Vec::new(),
            keyed_maps: Vec::new(),
            timers: Vec::new(),
        }
    }

    fn entry_count(&self) -> usize {
        // Operator lists are always rejected, so they contribute nothing here.
        self.keyed_values.len() + self.keyed_lists.len() + self.keyed_maps.len() + self.timers.len()
    }
}

/// Identity of one keyed state entry. `kind` keeps keyed values, lists and maps
/// in their own namespaces, matching `StateStore`'s three independent maps.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct EntryId {
    kind: u8,
    state_id: String,
    encoded_key: Vec<u8>,
    name: String,
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct TimerId {
    state_id: String,
    encoded_key: Vec<u8>,
    timestamp_ms: i64,
}

struct PendingTimer {
    timestamp_ms: i64,
    old_seq: u64,
    source_rank: usize,
    state_id: String,
    encoded_key: Vec<u8>,
    key: Value,
    target_unit: u8,
}

/// Order the decoded sources canonically and verify that the scoped layout is
/// complete. Scoped sources are ordered by unit; legacy unscoped shards are
/// ordered by snapshot digest, then original position.
fn canonical_sources(decoded: Vec<DecodedSource>) -> Result<Vec<SourceShard>, EngineError> {
    let scoped_count = decoded
        .iter()
        .filter(|source| source.snapshot.scope.is_some())
        .count();
    if scoped_count == 0 {
        let mut legacy = decoded;
        legacy.sort_by(|left, right| {
            left.digest
                .cmp(&right.digest)
                .then(left.index.cmp(&right.index))
        });
        return Ok(legacy
            .into_iter()
            .enumerate()
            .map(|(rank, source)| SourceShard {
                label: format!("legacy shard {rank}"),
                snapshot: source.snapshot,
            })
            .collect());
    }
    if scoped_count != decoded.len() {
        return Err(EngineError::new(
            "source_scope_mismatch",
            format!(
                "source mixes {scoped_count} scoped store(s) with {} unscoped store(s); provide either one scoped store per old unit or unscoped legacy shard(s)",
                decoded.len() - scoped_count
            ),
        ));
    }
    let Some(first) = decoded.first() else {
        return Err(EngineError::new(
            "missing_source_states",
            "rescale requires at least one source state store",
        ));
    };
    let old_sharding = first
        .snapshot
        .scope
        .as_ref()
        .map(|scope| scope.sharding.clone())
        .ok_or_else(|| {
            EngineError::new(
                "source_scope_mismatch",
                "scoped source stores are missing their unit scope",
            )
        })?;
    let mut by_unit: BTreeMap<u8, DecodedSource> = BTreeMap::new();
    for source in decoded {
        let Some(scope) = source.snapshot.scope.as_ref() else {
            return Err(EngineError::new(
                "source_scope_mismatch",
                "scoped source stores are missing their unit scope",
            ));
        };
        let unit = scope.unit;
        let sharding = scope.sharding.clone();
        if sharding != old_sharding {
            return Err(EngineError::new(
                "source_scope_mismatch",
                format!(
                    "source for unit {unit} uses a different sharding layout ({} keyGroups / {} units) than unit 0 ({} keyGroups / {} units)",
                    sharding.key_groups,
                    sharding.units,
                    old_sharding.key_groups,
                    old_sharding.units
                ),
            ));
        }
        if by_unit.insert(unit, source).is_some() {
            return Err(EngineError::new(
                "duplicate_source_unit",
                format!("source contains more than one state store for unit {unit}"),
            ));
        }
    }
    let mut sources = Vec::with_capacity(by_unit.len());
    for unit in 0..old_sharding.units {
        let Some(source) = by_unit.remove(&unit) else {
            return Err(EngineError::new(
                "missing_source_unit",
                format!(
                    "source is missing the state store for unit {unit} of the old {}-unit layout",
                    old_sharding.units
                ),
            ));
        };
        sources.push(SourceShard {
            label: format!("unit {unit}"),
            snapshot: source.snapshot,
        });
    }
    if let Some((unit, _)) = by_unit.into_iter().next() {
        return Err(EngineError::new(
            "source_scope_mismatch",
            format!(
                "source contains unit {unit} outside the old {}-unit layout",
                old_sharding.units
            ),
        ));
    }
    Ok(sources)
}

/// All sources must have been captured at the same event-time watermark.
fn common_watermark(sources: &[SourceShard]) -> Result<Option<i64>, EngineError> {
    let Some(first) = sources.first() else {
        return Err(EngineError::new(
            "missing_source_states",
            "rescale requires at least one source state store",
        ));
    };
    let watermark = first.snapshot.watermark;
    for source in &sources[1..] {
        if source.snapshot.watermark != watermark {
            return Err(EngineError::new(
                "watermark_mismatch",
                format!(
                    "source watermarks disagree: {} has {}, {} has {}; all sources must be captured at the same watermark",
                    first.label,
                    watermark_label(watermark),
                    source.label,
                    watermark_label(source.snapshot.watermark),
                ),
            ));
        }
    }
    Ok(watermark)
}

fn watermark_label(watermark: Option<i64>) -> String {
    match watermark {
        Some(value) => value.to_string(),
        None => "no watermark".to_owned(),
    }
}

/// Operator lists are non-keyed state. Moving them without an operator-aware
/// migration would either drop join buffers or merge them across units, so any
/// non-empty list fails closed.
fn reject_operator_lists(sources: &[SourceShard]) -> Result<(), EngineError> {
    for source in sources {
        if let Some(list) = source.snapshot.operator_lists.first() {
            return Err(EngineError::new(
                "unscalable_operator_state",
                format!(
                    "source {} holds {} item(s) of non-keyed operator state {}/{}; operator lists (for example interval/lookup join buffers) require a dedicated migration and are not moved by rescale",
                    source.label,
                    list.values.len(),
                    list.state_id,
                    list.name,
                ),
            ));
        }
    }
    Ok(())
}

fn target_unit_for_key(key: &Value, target: &ShardingSpec) -> Result<u8, EngineError> {
    let key_group = key_group_for(key, target)?;
    Ok(target.unit_for_key_group(key_group))
}

fn claim_entry(
    seen: &mut BTreeMap<EntryId, String>,
    id: EntryId,
    state_id: &str,
    key: &Value,
    name: &str,
    kind: &str,
    source_label: &str,
) -> Result<(), EngineError> {
    if let Some(first_label) = seen.get(&id) {
        return Err(EngineError::new(
            "duplicate_state",
            format!(
                "keyed {kind} entry {state_id} key {key} name {name} appears in both {first_label} and {source_label}; refusing to overwrite or drop state"
            ),
        ));
    }
    seen.insert(id, source_label.to_owned());
    Ok(())
}

fn build_target_stores(
    sources: &[SourceShard],
    target: &ShardingSpec,
    watermark: Option<i64>,
) -> Result<Vec<StateStore>, EngineError> {
    let mut units: Vec<TargetUnit> = (0..target.units).map(|_| TargetUnit::new()).collect();
    let mut seen_entries: BTreeMap<EntryId, String> = BTreeMap::new();

    for source in sources {
        for entry in &source.snapshot.keyed_values {
            let id = EntryId {
                kind: KIND_KEYED_VALUE,
                state_id: entry.state_id.clone(),
                encoded_key: canonical_key(&entry.key)?,
                name: entry.name.clone(),
            };
            claim_entry(
                &mut seen_entries,
                id,
                &entry.state_id,
                &entry.key,
                &entry.name,
                "value",
                &source.label,
            )?;
            let unit = target_unit_for_key(&entry.key, target)?;
            units[usize::from(unit)].keyed_values.push(entry.clone());
        }
        for entry in &source.snapshot.keyed_lists {
            let id = EntryId {
                kind: KIND_KEYED_LIST,
                state_id: entry.state_id.clone(),
                encoded_key: canonical_key(&entry.key)?,
                name: entry.name.clone(),
            };
            claim_entry(
                &mut seen_entries,
                id,
                &entry.state_id,
                &entry.key,
                &entry.name,
                "list",
                &source.label,
            )?;
            let unit = target_unit_for_key(&entry.key, target)?;
            units[usize::from(unit)].keyed_lists.push(entry.clone());
        }
        for entry in &source.snapshot.keyed_maps {
            let id = EntryId {
                kind: KIND_KEYED_MAP,
                state_id: entry.state_id.clone(),
                encoded_key: canonical_key(&entry.key)?,
                name: entry.name.clone(),
            };
            claim_entry(
                &mut seen_entries,
                id,
                &entry.state_id,
                &entry.key,
                &entry.name,
                "map",
                &source.label,
            )?;
            let unit = target_unit_for_key(&entry.key, target)?;
            units[usize::from(unit)].keyed_maps.push(entry.clone());
        }
    }

    // Merge timer sets, reject duplicates across sources, then renumber in the
    // canonical global firing order defined in the module documentation.
    let mut pending_timers: Vec<PendingTimer> = Vec::new();
    let mut seen_timers: BTreeMap<TimerId, String> = BTreeMap::new();
    for (source_rank, source) in sources.iter().enumerate() {
        for timer in &source.snapshot.timers {
            let encoded_key = canonical_key(&timer.key)?;
            let timer_id = TimerId {
                state_id: timer.state_id.clone(),
                encoded_key: encoded_key.clone(),
                timestamp_ms: timer.timestamp_ms,
            };
            if let Some(first_label) = seen_timers.get(&timer_id) {
                return Err(EngineError::new(
                    "duplicate_timer",
                    format!(
                        "timer {}/{} at {} appears in both {first_label} and {}; refusing to merge duplicate timers",
                        timer.state_id, timer.key, timer.timestamp_ms, source.label
                    ),
                ));
            }
            seen_timers.insert(timer_id, source.label.clone());
            pending_timers.push(PendingTimer {
                timestamp_ms: timer.timestamp_ms,
                old_seq: timer.seq,
                source_rank,
                state_id: timer.state_id.clone(),
                encoded_key,
                key: timer.key.clone(),
                target_unit: target_unit_for_key(&timer.key, target)?,
            });
        }
    }
    pending_timers.sort_by(|left, right| {
        (
            left.timestamp_ms,
            left.old_seq,
            left.source_rank,
            left.state_id.as_str(),
            left.encoded_key.as_slice(),
        )
            .cmp(&(
                right.timestamp_ms,
                right.old_seq,
                right.source_rank,
                right.state_id.as_str(),
                right.encoded_key.as_slice(),
            ))
    });
    let timer_count = pending_timers.len() as u64;
    for (new_seq, timer) in pending_timers.into_iter().enumerate() {
        units[usize::from(timer.target_unit)]
            .timers
            .push(TimerSnapshot {
                state_id: timer.state_id,
                key: timer.key,
                timestamp_ms: timer.timestamp_ms,
                seq: new_seq as u64,
            });
    }

    let mut stores = Vec::with_capacity(units.len());
    for (index, unit_build) in units.into_iter().enumerate() {
        let unit = u8::try_from(index).map_err(|_| {
            EngineError::new(
                "invalid_sharding",
                "target unit index exceeds the supported range",
            )
        })?;
        let entry_count = unit_build.entry_count();
        if entry_count > MAX_STATE_ENTRIES {
            return Err(EngineError::new(
                "state_limit_exceeded",
                format!(
                    "rescaled target unit {unit} would hold {entry_count} state entries, above the {MAX_STATE_ENTRIES} entry limit"
                ),
            ));
        }
        if unit_build.timers.len() > MAX_STATE_TIMERS {
            return Err(EngineError::new(
                "state_limit_exceeded",
                format!(
                    "rescaled target unit {unit} would hold {} timers, above the {MAX_STATE_TIMERS} timer limit",
                    unit_build.timers.len()
                ),
            ));
        }
        let scope = UnitScope::new(target.clone(), unit)?;
        let snapshot = TargetSnapshot {
            encoding: STATE_ENCODING,
            scope: scope.clone(),
            watermark,
            next_timer_seq: timer_count,
            keyed_values: unit_build.keyed_values,
            keyed_lists: unit_build.keyed_lists,
            keyed_maps: unit_build.keyed_maps,
            operator_lists: Vec::new(),
            timers: unit_build.timers,
        };
        let value = serde_json::to_value(&snapshot).map_err(|_| {
            EngineError::new(
                "invalid_snapshot",
                format!("rescaled target unit {unit} is not JSON serializable"),
            )
        })?;
        let store = StateStore::restore_scoped(&value, &scope).map_err(|error| {
            EngineError::new(
                error.code,
                format!(
                    "rescaled target unit {unit} failed state validation: {}",
                    error.message
                ),
            )
        })?;
        stores.push(store);
    }
    Ok(stores)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::key::{SHARDING_ALGORITHM, SHARDING_VERSION, assign_key};
    use crate::plan::state::{FiredTimer, MAX_STATE_VALUE_BYTES};
    use crate::plan::stream::ReferenceRunner;
    use crate::plan::{CompiledPlan, PlanError, PluginResolver, ResolvedPlugin, compile_request};
    use serde_json::json;
    use std::collections::BTreeSet;

    fn sharding(key_groups: u16, units: u8) -> ShardingSpec {
        ShardingSpec {
            algorithm: SHARDING_ALGORITHM.to_owned(),
            version: SHARDING_VERSION,
            key_groups,
            units,
        }
    }

    fn snapshot_digests(stores: &[StateStore]) -> Vec<String> {
        stores.iter().map(StateStore::snapshot_digest).collect()
    }

    fn keys_for_units(sharding: &ShardingSpec) -> Vec<Value> {
        (0..sharding.units)
            .map(|unit| {
                (0..)
                    .map(|index| json!({"id": index}))
                    .find(|key| assign_key(key, sharding).expect("valid sharding").1 == unit)
                    .expect("every unit owns at least one key")
            })
            .collect()
    }

    fn unique_keys(shardings: &[&ShardingSpec]) -> Vec<Value> {
        let mut keys = Vec::new();
        let mut seen = BTreeSet::new();
        for sharding in shardings {
            for key in keys_for_units(sharding) {
                let encoded = canonical_key(&key).expect("valid key");
                if seen.insert(encoded) {
                    keys.push(key);
                }
            }
        }
        keys
    }

    /// Group keys (`[region]`, the shape `flowra.tumbling-window` stores) that
    /// cover every unit of each supplied sharding layout.
    fn regions_for_units(shardings: &[&ShardingSpec]) -> Vec<String> {
        let mut regions: Vec<String> = Vec::new();
        for sharding in shardings {
            for unit in 0..sharding.units {
                let region = (0..)
                    .map(|index| format!("region-{index}"))
                    .find(|region| {
                        assign_key(&json!([region.as_str()]), sharding)
                            .expect("valid sharding")
                            .1
                            == unit
                    })
                    .expect("every unit owns at least one region");
                if !regions.contains(&region) {
                    regions.push(region);
                }
            }
        }
        regions
    }

    fn keyed_values(stores: &[StateStore]) -> BTreeMap<(String, Vec<u8>, String), Value> {
        let mut entries = BTreeMap::new();
        for store in stores {
            for entry in store.snapshot()["keyedValues"]
                .as_array()
                .expect("keyedValues array")
            {
                let id = (
                    entry["stateId"].as_str().expect("stateId").to_owned(),
                    canonical_key(&entry["key"]).expect("valid key"),
                    entry["name"].as_str().expect("name").to_owned(),
                );
                assert!(
                    entries.insert(id, entry["value"].clone()).is_none(),
                    "keyed value duplicated across stores"
                );
            }
        }
        entries
    }

    fn keyed_lists(stores: &[StateStore]) -> BTreeMap<(String, Vec<u8>, String), Vec<Value>> {
        let mut entries = BTreeMap::new();
        for store in stores {
            for entry in store.snapshot()["keyedLists"]
                .as_array()
                .expect("keyedLists array")
            {
                let id = (
                    entry["stateId"].as_str().expect("stateId").to_owned(),
                    canonical_key(&entry["key"]).expect("valid key"),
                    entry["name"].as_str().expect("name").to_owned(),
                );
                let values: Vec<Value> = entry["values"]
                    .as_array()
                    .expect("keyed list values")
                    .clone();
                assert!(
                    entries.insert(id, values).is_none(),
                    "keyed list duplicated across stores"
                );
            }
        }
        entries
    }

    fn keyed_maps(
        stores: &[StateStore],
    ) -> BTreeMap<(String, Vec<u8>, String), BTreeMap<String, Value>> {
        let mut entries = BTreeMap::new();
        for store in stores {
            for entry in store.snapshot()["keyedMaps"]
                .as_array()
                .expect("keyedMaps array")
            {
                let id = (
                    entry["stateId"].as_str().expect("stateId").to_owned(),
                    canonical_key(&entry["key"]).expect("valid key"),
                    entry["name"].as_str().expect("name").to_owned(),
                );
                let map: BTreeMap<String, Value> = entry["entries"]
                    .as_array()
                    .expect("keyed map entries")
                    .iter()
                    .map(|item| {
                        (
                            item["mapKey"].as_str().expect("mapKey").to_owned(),
                            item["value"].clone(),
                        )
                    })
                    .collect();
                assert!(
                    entries.insert(id, map).is_none(),
                    "keyed map duplicated across stores"
                );
            }
        }
        entries
    }

    fn put_keyed_entry(store: &mut StateStore, index: usize, key: &Value) {
        let value = i64::try_from(index).expect("test index fits i64");
        store
            .keyed_put("job/sum", key, "sum", json!(value * 10 + 1))
            .unwrap();
        store
            .keyed_put("job/sum", key, "count", json!(value + 1))
            .unwrap();
        store
            .keyed_put("job/other", key, "sum", json!(value))
            .unwrap();
        store
            .keyed_list_add("job/history", key, "events", json!({"seq": value}))
            .unwrap();
        store
            .keyed_list_add("job/history", key, "events", json!({"seq": value + 1}))
            .unwrap();
        store
            .keyed_map_put("job/window", key, "window_sum", "0", json!(value * 2))
            .unwrap();
        store
            .keyed_map_put(
                "job/window",
                key,
                "window_sum",
                "60000",
                json!(value * 2 + 1),
            )
            .unwrap();
    }

    fn put_keyed_entries(store: &mut StateStore, keys: &[Value]) {
        for (index, key) in keys.iter().enumerate() {
            put_keyed_entry(store, index, key);
        }
    }

    fn put_scoped_entries(stores: &mut [StateStore], old: &ShardingSpec, keys: &[Value]) {
        for (index, key) in keys.iter().enumerate() {
            let unit = assign_key(key, old).expect("valid key").1;
            put_keyed_entry(&mut stores[usize::from(unit)], index, key);
        }
    }

    fn wrong_unit_store(stores: &[StateStore], owner_unit: u8, units: u8) -> &StateStore {
        let wrong_unit = (owner_unit + 1) % units;
        stores
            .iter()
            .find(|store| store.scope().is_some_and(|scope| scope.unit == wrong_unit))
            .expect("a store exists for every unit")
    }

    /// Verify every target entry belongs to the target unit whose store holds
    /// it, that the owning store returns it, and that another unit rejects the
    /// same key with `state_not_owned`.
    fn assert_target_ownership(stores: &[StateStore], target: &ShardingSpec) {
        assert_eq!(stores.len(), usize::from(target.units));
        for (unit, store) in stores.iter().enumerate() {
            let expected_unit = u8::try_from(unit).expect("unit index fits u8");
            let scope = store.scope().expect("target stores must be scoped");
            assert_eq!(scope.sharding, *target);
            assert_eq!(scope.unit, expected_unit);
            let snapshot = store.snapshot();
            // A one-unit layout has no other unit to reject the key.
            let wrong_store =
                (target.units > 1).then(|| wrong_unit_store(stores, expected_unit, target.units));

            for entry in snapshot["keyedValues"].as_array().unwrap() {
                let state_id = entry["stateId"].as_str().unwrap();
                let key = &entry["key"];
                let name = entry["name"].as_str().unwrap();
                assert_eq!(assign_key(key, target).unwrap().1, expected_unit);
                assert_eq!(
                    store.keyed_get(state_id, key, name).unwrap().as_ref(),
                    Some(&entry["value"])
                );
                if let Some(wrong_store) = wrong_store {
                    assert_eq!(
                        wrong_store.keyed_get(state_id, key, name).unwrap_err().code,
                        "state_not_owned"
                    );
                }
            }
            for entry in snapshot["keyedLists"].as_array().unwrap() {
                let state_id = entry["stateId"].as_str().unwrap();
                let key = &entry["key"];
                let name = entry["name"].as_str().unwrap();
                assert_eq!(assign_key(key, target).unwrap().1, expected_unit);
                assert_eq!(
                    store.keyed_list_get(state_id, key, name).unwrap(),
                    entry["values"].as_array().unwrap().clone()
                );
                if let Some(wrong_store) = wrong_store {
                    assert_eq!(
                        wrong_store
                            .keyed_list_get(state_id, key, name)
                            .unwrap_err()
                            .code,
                        "state_not_owned"
                    );
                }
            }
            for entry in snapshot["keyedMaps"].as_array().unwrap() {
                let state_id = entry["stateId"].as_str().unwrap();
                let key = &entry["key"];
                let name = entry["name"].as_str().unwrap();
                assert_eq!(assign_key(key, target).unwrap().1, expected_unit);
                let expected_map: BTreeMap<String, Value> = entry["entries"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|item| {
                        (
                            item["mapKey"].as_str().unwrap().to_owned(),
                            item["value"].clone(),
                        )
                    })
                    .collect();
                assert_eq!(
                    store.keyed_map_entries(state_id, key, name).unwrap(),
                    expected_map
                );
                if let Some(wrong_store) = wrong_store {
                    assert_eq!(
                        wrong_store
                            .keyed_map_entries(state_id, key, name)
                            .unwrap_err()
                            .code,
                        "state_not_owned"
                    );
                }
            }
        }
    }

    #[test]
    fn keyed_state_is_repartitioned_without_loss_or_misplacement() {
        let old = sharding(8, 2);
        let target = sharding(16, 4);
        let keys = unique_keys(&[&old, &target]);
        let mut old_stores: Vec<StateStore> = (0..old.units)
            .map(|unit| StateStore::scoped(old.clone(), unit).unwrap())
            .collect();
        put_scoped_entries(&mut old_stores, &old, &keys);
        let before = snapshot_digests(&old_stores);

        let scaled = rescale(&old_stores, &target).unwrap();
        assert_eq!(scaled.len(), usize::from(target.units));
        // Sources are read-only and returned state is re-scoped to the target.
        assert_eq!(snapshot_digests(&old_stores), before);
        assert_target_ownership(&scaled, &target);

        // Every keyed entry (all three kinds and several stateIds/names) is
        // present exactly once with its payload unchanged.
        assert_eq!(keyed_values(&scaled), keyed_values(&old_stores));
        assert_eq!(keyed_lists(&scaled), keyed_lists(&old_stores));
        assert_eq!(keyed_maps(&scaled), keyed_maps(&old_stores));
        for store in &scaled {
            assert_eq!(store.watermark(), None);
            assert!(
                store.snapshot()["operatorLists"]
                    .as_array()
                    .unwrap()
                    .is_empty()
            );
        }

        // Same input and permuted scoped input both produce identical snapshots.
        let repeated = rescale(&old_stores, &target).unwrap();
        assert_eq!(snapshot_digests(&scaled), snapshot_digests(&repeated));
        let mut reversed_sources = old_stores.clone();
        reversed_sources.reverse();
        let reordered = rescale(&reversed_sources, &target).unwrap();
        assert_eq!(snapshot_digests(&scaled), snapshot_digests(&reordered));

        // Snapshot-level API accepts the same state and is equally deterministic.
        let snapshots: Vec<Value> = old_stores.iter().map(StateStore::snapshot).collect();
        let via_snapshots = rescale_snapshots(&snapshots, &target).unwrap();
        assert_eq!(snapshot_digests(&scaled), snapshot_digests(&via_snapshots));

        // Round trip 2 -> 4 -> 2 restores byte-identical per-unit snapshots.
        let round_trip = rescale(&scaled, &old).unwrap();
        assert_eq!(round_trip.len(), 2);
        for (unit, (original, restored)) in old_stores.iter().zip(&round_trip).enumerate() {
            assert_eq!(restored.scope().unwrap().sharding, old);
            assert_eq!(
                restored.scope().unwrap().unit,
                u8::try_from(unit).expect("unit fits u8")
            );
            assert_eq!(restored.snapshot(), original.snapshot());
            assert_eq!(restored.snapshot_digest(), original.snapshot_digest());
        }

        // Downscale 2 -> 1 keeps every entry and places all of it on unit 0.
        let merged = rescale(&old_stores, &sharding(8, 1)).unwrap();
        assert_eq!(merged.len(), 1);
        assert_eq!(merged[0].scope().unwrap().unit, 0);
        assert_eq!(keyed_values(&merged), keyed_values(&old_stores));
        assert_eq!(keyed_lists(&merged), keyed_lists(&old_stores));
        assert_eq!(keyed_maps(&merged), keyed_maps(&old_stores));
        assert_target_ownership(&merged, &sharding(8, 1));
    }

    #[test]
    fn unscoped_source_scales_to_target_units_and_legacy_shards_merge() {
        let old = sharding(8, 2);
        let target = sharding(16, 4);
        let keys = unique_keys(&[&old, &target]);

        // A single unscoped store is the usual F08/reference-runner shape.
        let mut source = StateStore::new();
        put_keyed_entries(&mut source, &keys);
        let before = source.snapshot();
        let scaled = rescale(std::slice::from_ref(&source), &target).unwrap();
        assert_eq!(scaled.len(), 4);
        assert_eq!(source.snapshot(), before);
        assert_target_ownership(&scaled, &target);
        assert_eq!(
            keyed_values(&scaled),
            keyed_values(std::slice::from_ref(&source))
        );
        assert_eq!(
            keyed_lists(&scaled),
            keyed_lists(std::slice::from_ref(&source))
        );
        assert_eq!(
            keyed_maps(&scaled),
            keyed_maps(std::slice::from_ref(&source))
        );

        // Disjoint legacy unscoped shards are accepted as one old layout.
        let split = keys.len() / 2;
        let mut first = StateStore::new();
        put_keyed_entries(&mut first, &keys[..split]);
        let mut second = StateStore::new();
        for (offset, key) in keys[split..].iter().enumerate() {
            put_keyed_entry(&mut second, split + offset, key);
        }
        let merged = rescale(&[first.clone(), second.clone()], &target).unwrap();
        assert_eq!(keyed_values(&merged), keyed_values(&[first, second]));
        assert_target_ownership(&merged, &target);
    }

    #[test]
    fn timers_follow_target_owners_and_keep_their_firing_order() {
        let target = sharding(8, 4);
        let keys = keys_for_units(&target);
        let mut source = StateStore::new();
        let registrations: [(usize, &str, i64); 11] = [
            (0, "job/window", 300),
            (1, "job/window", 100),
            (0, "job/window", 100),
            (2, "job/other", 200),
            (3, "job/window", 100),
            (2, "job/window", 300),
            (1, "job/other", 200),
            (0, "job/other", 300),
            (3, "job/window", 200),
            (1, "job/window", 300),
            (2, "job/other", 100),
        ];
        for (key_index, state_id, timestamp) in registrations {
            assert!(
                source
                    .register_event_timer(state_id, &keys[key_index], timestamp)
                    .unwrap()
            );
        }
        source.advance_watermark(50).unwrap();
        let source_before = source.snapshot();

        // The source's global firing order is F08's (timestamp, seq) order.
        let mut source_timers: Vec<(i64, u64, String, Value)> = source_before["timers"]
            .as_array()
            .unwrap()
            .iter()
            .map(|timer| {
                (
                    timer["timestampMs"].as_i64().unwrap(),
                    timer["seq"].as_u64().unwrap(),
                    timer["stateId"].as_str().unwrap().to_owned(),
                    timer["key"].clone(),
                )
            })
            .collect();
        source_timers.sort_by_key(|timer| (timer.0, timer.1));
        let source_order: Vec<(String, Value, i64)> = source_timers
            .iter()
            .map(|(timestamp, _, state_id, key)| (state_id.clone(), key.clone(), *timestamp))
            .collect();
        let timer_count = source_order.len() as u64;
        assert_eq!(timer_count, 11);

        let scaled = rescale(std::slice::from_ref(&source), &target).unwrap();
        assert_eq!(source.snapshot(), source_before);
        assert_eq!(scaled.len(), 4);

        // Every target store inherits the watermark, gets nextTimerSeq = N, and
        // holds only timers for keys it owns.
        let mut target_timers: Vec<(u64, u8, String, Value, i64)> = Vec::new();
        for store in &scaled {
            assert_eq!(store.watermark(), Some(50));
            let unit = store.scope().unwrap().unit;
            let snapshot = store.snapshot();
            assert_eq!(snapshot["nextTimerSeq"], json!(timer_count));
            for timer in snapshot["timers"].as_array().unwrap() {
                let key = timer["key"].clone();
                assert_eq!(assign_key(&key, &target).unwrap().1, unit);
                target_timers.push((
                    timer["seq"].as_u64().unwrap(),
                    unit,
                    timer["stateId"].as_str().unwrap().to_owned(),
                    key,
                    timer["timestampMs"].as_i64().unwrap(),
                ));
            }
        }
        target_timers.sort_by_key(|timer| timer.0);
        assert_eq!(
            target_timers
                .iter()
                .map(|timer| timer.0)
                .collect::<Vec<_>>(),
            (0..timer_count).collect::<Vec<_>>()
        );
        let target_order: Vec<(String, Value, i64)> = target_timers
            .iter()
            .map(|(_, _, state_id, key, timestamp)| (state_id.clone(), key.clone(), *timestamp))
            .collect();
        // New sequence order is exactly the source's global firing order.
        assert_eq!(target_order, source_order);

        // Each unit's local firing order is the source global order restricted
        // to the timers that unit owns.
        let mut expected_by_unit: BTreeMap<u8, Vec<(String, Value, i64)>> = BTreeMap::new();
        for (state_id, key, timestamp) in &source_order {
            let unit = assign_key(key, &target).unwrap().1;
            expected_by_unit.entry(unit).or_default().push((
                state_id.clone(),
                key.clone(),
                *timestamp,
            ));
        }
        let mut firing_targets = scaled.clone();
        let mut fired_all: Vec<(String, Value, i64)> = Vec::new();
        for store in &mut firing_targets {
            let unit = store.scope().unwrap().unit;
            let mut local: Vec<(i64, u64, String, Value)> = store.snapshot()["timers"]
                .as_array()
                .unwrap()
                .iter()
                .map(|timer| {
                    (
                        timer["timestampMs"].as_i64().unwrap(),
                        timer["seq"].as_u64().unwrap(),
                        timer["stateId"].as_str().unwrap().to_owned(),
                        timer["key"].clone(),
                    )
                })
                .collect();
            local.sort_by_key(|timer| (timer.0, timer.1));
            let local_order: Vec<(String, Value, i64)> = local
                .into_iter()
                .map(|(timestamp, _, state_id, key)| (state_id, key, timestamp))
                .collect();
            assert_eq!(local_order, expected_by_unit[&unit]);

            let fired: Vec<FiredTimer> = store.advance_watermark(1_000).unwrap();
            let fired_order: Vec<(String, Value, i64)> = fired
                .iter()
                .map(|timer| {
                    (
                        timer.state_id.clone(),
                        timer.key.clone(),
                        timer.timestamp_ms,
                    )
                })
                .collect();
            assert_eq!(fired_order, expected_by_unit[&unit]);
            fired_all.extend(fired_order);
            assert!(store.snapshot()["timers"].as_array().unwrap().is_empty());
        }
        let mut firing_source = source.clone();
        let source_fired: Vec<(String, Value, i64)> = firing_source
            .advance_watermark(1_000)
            .unwrap()
            .into_iter()
            .map(|timer| (timer.state_id, timer.key, timer.timestamp_ms))
            .collect();
        assert_eq!(source_fired, source_order);
        let normalize = |events: &[(String, Value, i64)]| -> BTreeSet<(String, String, i64)> {
            events
                .iter()
                .map(|(state_id, key, timestamp)| {
                    (
                        state_id.clone(),
                        serde_json::to_string(key).expect("key serializes"),
                        *timestamp,
                    )
                })
                .collect()
        };
        assert_eq!(normalize(&fired_all), normalize(&source_fired));

        // nextTimerSeq = N lets a post-migration timer start after every
        // migrated sequence and append at the same timestamp behind them.
        let unit0_key = keys
            .iter()
            .find(|key| assign_key(key, &target).unwrap().1 == 0)
            .expect("key for unit 0");
        let mut extended = scaled[0].clone();
        assert!(
            extended
                .register_event_timer("job/new", unit0_key, 100)
                .unwrap()
        );
        let extended_snapshot = extended.snapshot();
        assert_eq!(extended_snapshot["nextTimerSeq"], json!(timer_count + 1));
        let new_timer = extended_snapshot["timers"]
            .as_array()
            .unwrap()
            .iter()
            .find(|timer| timer["stateId"] == "job/new")
            .expect("new timer is present");
        assert_eq!(new_timer["seq"], json!(timer_count));
    }

    /// Simulate a tumbling-window firing: each due timer maps back to the
    /// `window_sum` entry for its window start, consumes that state and emits
    /// `(group, windowStart, sum)`.
    fn fire_window_events(
        stores: &mut [StateStore],
        state_id: &str,
        watermark: i64,
        size_ms: i64,
        lateness_ms: i64,
    ) -> BTreeSet<(String, i64, i64)> {
        let mut events = BTreeSet::new();
        for store in stores {
            for timer in store.advance_watermark(watermark).unwrap() {
                assert_eq!(timer.state_id, state_id);
                let Value::Array(parts) = &timer.key else {
                    panic!("window timer key must be the group-key array");
                };
                let group = parts
                    .iter()
                    .map(|part| part.as_str().expect("window group component").to_owned())
                    .collect::<Vec<_>>()
                    .join("|");
                let end = timer.timestamp_ms - lateness_ms;
                let start = end - size_ms;
                let window = start.to_string();
                let sum = store
                    .keyed_map_get(&timer.state_id, &timer.key, "window_sum", &window)
                    .unwrap()
                    .expect("window state exists when its timer fires")
                    .as_i64()
                    .expect("window sum is an integer");
                store
                    .keyed_map_remove(&timer.state_id, &timer.key, "window_sum", &window)
                    .unwrap();
                events.insert((group, start, sum));
            }
        }
        events
    }

    #[test]
    fn tumbling_window_state_and_timers_emit_identical_outputs_after_rescale() {
        let old = sharding(8, 2);
        let target = sharding(16, 4);
        let regions = regions_for_units(&[&old, &target]);
        let node_state_id = "job/windows";
        let size_ms = 60_000;
        let lateness_ms = 5_000;
        let mut old_stores: Vec<StateStore> = (0..old.units)
            .map(|unit| StateStore::scoped(old.clone(), unit).unwrap())
            .collect();
        let mut expected: BTreeSet<(String, i64, i64)> = BTreeSet::new();
        for (region_index, region) in regions.iter().enumerate() {
            let group_key = json!([region.as_str()]);
            let old_unit = assign_key(&group_key, &old).unwrap().1;
            let store = &mut old_stores[usize::from(old_unit)];
            for (window_index, start) in [0_i64, 60_000, 120_000].into_iter().enumerate() {
                let sum = 100
                    + i64::try_from(region_index * 10 + window_index).expect("test index fits i64");
                store
                    .keyed_map_put(
                        node_state_id,
                        &group_key,
                        "window_sum",
                        &start.to_string(),
                        json!(sum),
                    )
                    .unwrap();
                assert!(
                    store
                        .register_event_timer(
                            node_state_id,
                            &group_key,
                            start + size_ms + lateness_ms
                        )
                        .unwrap()
                );
                expected.insert((region.clone(), start, sum));
            }
        }
        assert_eq!(expected.len(), regions.len() * 3);
        let source_snapshot_before: Vec<Value> =
            old_stores.iter().map(StateStore::snapshot).collect();

        let scaled = rescale(&old_stores, &target).unwrap();
        assert_eq!(scaled.len(), 4);
        assert_eq!(
            old_stores
                .iter()
                .map(StateStore::snapshot)
                .collect::<Vec<_>>(),
            source_snapshot_before
        );
        assert_target_ownership(&scaled, &target);
        assert!(scaled.iter().all(|store| store.watermark().is_none()
            && !store.snapshot()["timers"].as_array().unwrap().is_empty()));

        // Wrong-unit access to window map state is rejected.
        let sample_key = json!([regions[0].as_str()]);
        let owner_unit = assign_key(&sample_key, &target).unwrap().1;
        let owner = scaled
            .iter()
            .find(|store| store.scope().unwrap().unit == owner_unit)
            .unwrap();
        assert!(
            owner
                .keyed_map_get(node_state_id, &sample_key, "window_sum", "0")
                .unwrap()
                .is_some()
        );
        assert_eq!(
            wrong_unit_store(&scaled, owner_unit, target.units)
                .keyed_map_get(node_state_id, &sample_key, "window_sum", "0")
                .unwrap_err()
                .code,
            "state_not_owned"
        );

        // Advance both layouts through the same watermark steps and compare the
        // complete window-event set.
        let mut source_firing = old_stores.clone();
        let mut target_firing = scaled.clone();
        let mut source_events = BTreeSet::new();
        let mut target_events = BTreeSet::new();
        for watermark in [65_000_i64, 125_000, 185_000] {
            source_events.extend(fire_window_events(
                &mut source_firing,
                node_state_id,
                watermark,
                size_ms,
                lateness_ms,
            ));
            target_events.extend(fire_window_events(
                &mut target_firing,
                node_state_id,
                watermark,
                size_ms,
                lateness_ms,
            ));
        }
        assert_eq!(source_events, expected);
        assert_eq!(target_events, expected);
        assert_eq!(target_events, source_events);
        for store in &target_firing {
            assert_eq!(store.watermark(), Some(185_000));
            assert!(store.snapshot()["timers"].as_array().unwrap().is_empty());
            assert!(store.snapshot()["keyedMaps"].as_array().unwrap().is_empty());
        }
    }

    /// A tumbling-window plan for the real `ReferenceRunner` operator.
    fn window_plan() -> Value {
        json!({
            "taskId": "orders-window",
            "nodes": [
                {"id": "orders", "operator": {"id": "flowra.change-input", "version": 1}, "config": {"mode": "append"}},
                {"id": "windows", "operator": {"id": "flowra.tumbling-window", "version": 1}, "config": {"groupBy": ["region"], "value": "amount", "time": "tsMs", "sizeMs": 60000, "allowedLatenessMs": 5000}},
                {"id": "out", "operator": {"id": "flowra.append-sink", "version": 1}}
            ],
            "edges": [
                {"from": "orders", "to": "windows"},
                {"from": "windows", "to": "out"}
            ]
        })
    }

    struct NoPlugins;

    impl PluginResolver for NoPlugins {
        fn resolve(&self, _id: &str, _version: &str) -> Result<ResolvedPlugin, PlanError> {
            Err(PlanError::new(
                "plugin_not_found",
                "",
                "rescale unit tests compile built-in operators only",
            ))
        }
    }

    fn compile(value: &Value) -> CompiledPlan {
        let (_, plan) = compile_request(value, &|_id| Ok(None), &NoPlugins)
            .expect("built-in window plan compiles");
        plan
    }

    fn window_output_rows(runners: &[ReferenceRunner]) -> BTreeSet<(String, i64, i64)> {
        let mut rows = BTreeSet::new();
        for runner in runners {
            for row in runner.outputs().get("out").into_iter().flatten() {
                rows.insert((
                    row["region"].as_str().expect("region").to_owned(),
                    row["windowStart"].as_i64().expect("windowStart"),
                    row["sum"].as_i64().expect("sum"),
                ));
            }
        }
        rows
    }

    #[test]
    fn reference_runner_window_outputs_match_after_scoped_rescale() {
        let plan = compile(&window_plan());
        let old = sharding(8, 2);
        let target = sharding(16, 4);
        let regions = regions_for_units(&[&old, &target]);

        let mut records = Vec::new();
        let mut expected_rows: BTreeSet<(String, i64, i64)> = BTreeSet::new();
        for (region_index, region) in regions.iter().enumerate() {
            let region_value = i64::try_from(region_index).expect("region index fits i64");
            for (window_index, start) in [0_i64, 60_000, 120_000].into_iter().enumerate() {
                let first = 10 + region_value + i64::try_from(window_index).expect("fits i64");
                let second = 5 + region_value;
                records.push(json!({"region": region, "amount": first, "tsMs": start + 1_000}));
                records.push(json!({"region": region, "amount": second, "tsMs": start + 2_000}));
                expected_rows.insert((region.clone(), start, first + second));
            }
        }

        // Baseline: one unscoped runner sees every record and fires in order.
        let mut baseline = ReferenceRunner::new(&plan).unwrap();
        baseline.feed("orders", &records).unwrap();
        baseline.advance_watermark(130_000).unwrap();
        let baseline_before = window_output_rows(std::slice::from_ref(&baseline));
        assert_eq!(baseline_before.len(), regions.len() * 2);

        // Old 2-unit layout: scoped runners only receive their own groups.
        let mut old_runners: Vec<ReferenceRunner> = (0..old.units)
            .map(|unit| {
                let empty = StateStore::scoped(old.clone(), unit).unwrap();
                ReferenceRunner::restore(&plan, &empty.snapshot()).unwrap()
            })
            .collect();
        for record in &records {
            let group_key = json!([record["region"].as_str().expect("region")]);
            let unit = assign_key(&group_key, &old).unwrap().1;
            old_runners[usize::from(unit)]
                .feed("orders", std::slice::from_ref(record))
                .unwrap();
        }
        for runner in &mut old_runners {
            runner.advance_watermark(130_000).unwrap();
        }
        let old_before = window_output_rows(&old_runners);
        assert_eq!(old_before, baseline_before);

        let old_stores: Vec<StateStore> = old_runners
            .iter()
            .map(|runner| runner.state().clone())
            .collect();
        for store in &old_stores {
            assert!(!store.snapshot()["timers"].as_array().unwrap().is_empty());
        }
        let old_digests = snapshot_digests(&old_stores);

        // Migrate the still-open window state and pending timers to 4 units.
        let scaled = rescale(&old_stores, &target).unwrap();
        assert_eq!(scaled.len(), 4);
        assert_eq!(snapshot_digests(&old_stores), old_digests);
        assert!(
            scaled
                .iter()
                .all(|store| store.watermark() == Some(130_000))
        );
        assert!(
            scaled
                .iter()
                .all(|store| !store.snapshot()["timers"].as_array().unwrap().is_empty())
        );

        // Each target unit continues firing the windows its keys own.
        let mut target_runners: Vec<ReferenceRunner> = scaled
            .iter()
            .map(|store| ReferenceRunner::restore(&plan, &store.snapshot()).unwrap())
            .collect();
        for runner in &mut target_runners {
            for watermark in [140_000_i64, 185_000, 200_000] {
                runner.advance_watermark(watermark).unwrap();
            }
        }
        baseline.advance_watermark(200_000).unwrap();

        let target_rows = window_output_rows(&target_runners);
        let baseline_rows = window_output_rows(std::slice::from_ref(&baseline));
        assert_eq!(baseline_rows, expected_rows);
        // Outputs fired before migration plus outputs fired after migration add
        // up to exactly the baseline output set.
        let mut combined = old_before;
        combined.extend(target_rows.clone());
        assert_eq!(combined, expected_rows);
        assert_eq!(target_rows.len(), regions.len());
        assert!(target_rows.iter().all(|(_, start, _)| *start == 120_000));
        let firing_units = target_runners
            .iter()
            .filter(|runner| {
                runner
                    .outputs()
                    .get("out")
                    .is_some_and(|rows| !rows.is_empty())
            })
            .count();
        assert_eq!(firing_units, usize::from(target.units));
    }

    #[test]
    fn non_empty_operator_lists_are_rejected_as_unscalable() {
        let target = sharding(8, 2);

        let mut interval = StateStore::new();
        interval
            .keyed_put("job/join", &json!({"id": 1}), "sum", json!(1))
            .unwrap();
        interval
            .operator_list_add("job/join", "left_buffer", json!({"id": 1, "ts": 10}))
            .unwrap();
        let error = rescale(std::slice::from_ref(&interval), &target).unwrap_err();
        assert_eq!(error.code, "unscalable_operator_state");
        assert!(
            error.message.contains("job/join/left_buffer"),
            "message was {}",
            error.message
        );

        // Lookup join buffers use the same non-keyed operator list and are
        // rejected even when there is no keyed state at all.
        let mut lookup = StateStore::new();
        lookup
            .operator_list_add("job/lookup", "entries", json!({"key": "a"}))
            .unwrap();
        let error = rescale(std::slice::from_ref(&lookup), &target).unwrap_err();
        assert_eq!(error.code, "unscalable_operator_state");
        assert!(
            error.message.contains("job/lookup/entries"),
            "message was {}",
            error.message
        );

        // Keyed state alone (keyed-sum, tumbling-window) remains migratable.
        let mut keyed = StateStore::new();
        keyed
            .keyed_put("job/join", &json!({"id": 1}), "sum", json!(1))
            .unwrap();
        assert!(rescale(&[keyed], &target).is_ok());
    }

    #[test]
    fn inconsistent_source_watermarks_are_rejected() {
        let old = sharding(8, 2);
        let target = sharding(8, 2);

        // No watermark vs. an advanced watermark.
        let mut left = StateStore::new();
        left.keyed_put("job/sum", &json!({"id": 1}), "sum", json!(1))
            .unwrap();
        let mut right = StateStore::new();
        right
            .keyed_put("job/sum", &json!({"id": 2}), "sum", json!(2))
            .unwrap();
        right.advance_watermark(100).unwrap();
        assert_eq!(
            rescale(&[left, right], &target).unwrap_err().code,
            "watermark_mismatch"
        );

        // Different advanced watermarks across old scoped units.
        let mut unit0 = StateStore::scoped(old.clone(), 0).unwrap();
        unit0.advance_watermark(100).unwrap();
        let mut unit1 = StateStore::scoped(old.clone(), 1).unwrap();
        unit1.advance_watermark(200).unwrap();
        let error = rescale(&[unit0, unit1], &target).unwrap_err();
        assert_eq!(error.code, "watermark_mismatch");
        assert!(
            error.message.contains("100") && error.message.contains("200"),
            "message was {}",
            error.message
        );

        // Equal watermarks are inherited by every target store.
        let mut unit0 = StateStore::scoped(old.clone(), 0).unwrap();
        unit0.advance_watermark(150).unwrap();
        let mut unit1 = StateStore::scoped(old, 1).unwrap();
        unit1.advance_watermark(150).unwrap();
        let scaled = rescale(&[unit0, unit1], &target).unwrap();
        assert!(scaled.iter().all(|store| store.watermark() == Some(150)));
    }

    #[test]
    fn duplicate_keyed_entries_and_timers_across_sources_are_rejected() {
        let target = sharding(8, 2);
        let key = json!({"id": 7});

        // Same keyed value in two legacy shards, with different payloads.
        let mut first = StateStore::new();
        first.keyed_put("job/sum", &key, "sum", json!(10)).unwrap();
        let mut second = StateStore::new();
        second.keyed_put("job/sum", &key, "sum", json!(20)).unwrap();
        let error = rescale(&[first, second], &target).unwrap_err();
        assert_eq!(error.code, "duplicate_state");
        assert!(
            error.message.contains("job/sum"),
            "message was {}",
            error.message
        );

        // Same keyed list entry in two legacy shards.
        let mut first = StateStore::new();
        first
            .keyed_list_add("job/history", &key, "events", json!("a"))
            .unwrap();
        let mut second = StateStore::new();
        second
            .keyed_list_add("job/history", &key, "events", json!("b"))
            .unwrap();
        assert_eq!(
            rescale(&[first, second], &target).unwrap_err().code,
            "duplicate_state"
        );

        // Same keyed map entry in two legacy shards: even disjoint map keys are
        // refused rather than merged or overwritten.
        let mut first = StateStore::new();
        first
            .keyed_map_put("job/window", &key, "window_sum", "0", json!(1))
            .unwrap();
        let mut second = StateStore::new();
        second
            .keyed_map_put("job/window", &key, "window_sum", "60000", json!(2))
            .unwrap();
        assert_eq!(
            rescale(&[first, second], &target).unwrap_err().code,
            "duplicate_state"
        );

        // Same timer triple in two legacy shards.
        let mut first = StateStore::new();
        first
            .register_event_timer("job/window", &key, 1_000)
            .unwrap();
        let mut second = StateStore::new();
        second
            .register_event_timer("job/window", &key, 1_000)
            .unwrap();
        second
            .register_event_timer("job/window", &key, 2_000)
            .unwrap();
        let error = rescale(&[first, second], &target).unwrap_err();
        assert_eq!(error.code, "duplicate_timer");
        assert!(
            error.message.contains("1000"),
            "message was {}",
            error.message
        );

        // Disjoint legacy shards remain a valid input.
        let mut first = StateStore::new();
        first
            .keyed_put("job/sum", &json!({"id": 1}), "sum", json!(1))
            .unwrap();
        let mut second = StateStore::new();
        second
            .keyed_put("job/sum", &json!({"id": 2}), "sum", json!(2))
            .unwrap();
        let scaled = rescale(&[first, second], &target).unwrap();
        assert_eq!(keyed_values(&scaled).len(), 2);
    }

    #[test]
    fn invalid_target_sharding_is_rejected_before_sources_are_read() {
        let mut source = StateStore::new();
        source
            .keyed_put("job/sum", &json!({"id": 1}), "sum", json!(1))
            .unwrap();
        let before = source.snapshot();

        let mut bad_algorithm = sharding(8, 2);
        bad_algorithm.algorithm = "murmur".to_owned();
        assert_eq!(
            rescale(std::slice::from_ref(&source), &bad_algorithm)
                .unwrap_err()
                .code,
            "unsupported_sharding_algorithm"
        );
        assert_eq!(
            rescale(&[], &bad_algorithm).unwrap_err().code,
            "unsupported_sharding_algorithm"
        );

        let mut bad_version = sharding(8, 2);
        bad_version.version = 2;
        assert_eq!(
            rescale(std::slice::from_ref(&source), &bad_version)
                .unwrap_err()
                .code,
            "unsupported_sharding_version"
        );

        for target in [
            ShardingSpec {
                key_groups: 0,
                ..sharding(8, 2)
            },
            ShardingSpec {
                units: 0,
                ..sharding(8, 2)
            },
            ShardingSpec {
                key_groups: 2,
                units: 3,
                ..sharding(8, 2)
            },
            ShardingSpec {
                key_groups: 16,
                units: 9,
                ..sharding(8, 2)
            },
        ] {
            assert_eq!(
                rescale(std::slice::from_ref(&source), &target)
                    .unwrap_err()
                    .code,
                "invalid_sharding",
                "target {target:?}"
            );
        }

        assert_eq!(source.snapshot(), before);
        assert_eq!(
            rescale(&[], &sharding(8, 2)).unwrap_err().code,
            "missing_source_states"
        );
    }

    #[test]
    fn source_scope_inconsistencies_are_rejected() {
        let old = sharding(8, 2);
        let target = sharding(16, 4);

        // Missing unit.
        let only_unit1 = StateStore::scoped(old.clone(), 1).unwrap();
        assert_eq!(
            rescale(&[only_unit1], &target).unwrap_err().code,
            "missing_source_unit"
        );

        // Duplicate unit.
        let first_unit0 = StateStore::scoped(old.clone(), 0).unwrap();
        let second_unit0 = StateStore::scoped(old.clone(), 0).unwrap();
        assert_eq!(
            rescale(&[first_unit0, second_unit0], &target)
                .unwrap_err()
                .code,
            "duplicate_source_unit"
        );

        // Scoped stores from two different old layouts.
        let unit0 = StateStore::scoped(old.clone(), 0).unwrap();
        let unit1 = StateStore::scoped(sharding(16, 2), 1).unwrap();
        assert_eq!(
            rescale(&[unit0, unit1], &target).unwrap_err().code,
            "source_scope_mismatch"
        );

        // A mix of scoped and unscoped sources.
        let scoped = StateStore::scoped(old, 0).unwrap();
        let unscoped = StateStore::new();
        assert_eq!(
            rescale(&[scoped, unscoped], &target).unwrap_err().code,
            "source_scope_mismatch"
        );
    }

    fn sample_snapshot() -> Value {
        let mut store = StateStore::new();
        store
            .keyed_put("job/sum", &json!({"id": 1}), "sum", json!(10))
            .unwrap();
        store
            .register_event_timer("job/sum", &json!({"id": 1}), 500)
            .unwrap();
        store.snapshot()
    }

    #[test]
    fn invalid_source_snapshots_are_rejected_instead_of_repaired() {
        let target = sharding(8, 2);
        let valid = sample_snapshot();
        assert!(rescale_snapshots(std::slice::from_ref(&valid), &target).is_ok());

        let mut bad_encoding = valid.clone();
        bad_encoding["encoding"] = json!("flowra-state@2");
        assert_eq!(
            rescale_snapshots(&[bad_encoding], &target)
                .unwrap_err()
                .code,
            "unsupported_state_encoding"
        );

        let mut unknown_field = valid.clone();
        unknown_field["extra"] = json!(true);
        assert_eq!(
            rescale_snapshots(&[unknown_field], &target)
                .unwrap_err()
                .code,
            "invalid_snapshot"
        );

        let mut missing_field = valid.clone();
        missing_field.as_object_mut().unwrap().remove("timers");
        assert_eq!(
            rescale_snapshots(&[missing_field], &target)
                .unwrap_err()
                .code,
            "invalid_snapshot"
        );

        let mut timer_at_watermark = valid.clone();
        timer_at_watermark["watermark"] = json!(500);
        assert_eq!(
            rescale_snapshots(&[timer_at_watermark], &target)
                .unwrap_err()
                .code,
            "invalid_snapshot"
        );

        let mut bad_timer_seq = valid.clone();
        bad_timer_seq["timers"][0]["seq"] = json!(5);
        assert_eq!(
            rescale_snapshots(&[bad_timer_seq], &target)
                .unwrap_err()
                .code,
            "invalid_snapshot"
        );

        let mut oversized_value = valid.clone();
        oversized_value["keyedValues"][0]["value"] = json!("x".repeat(MAX_STATE_VALUE_BYTES + 1));
        assert_eq!(
            rescale_snapshots(&[oversized_value], &target)
                .unwrap_err()
                .code,
            "invalid_snapshot"
        );

        let mut non_integer_key = valid.clone();
        non_integer_key["keyedValues"][0]["key"] = json!(1.5);
        assert_eq!(
            rescale_snapshots(&[non_integer_key], &target)
                .unwrap_err()
                .code,
            "invalid_snapshot"
        );

        let mut duplicate_in_snapshot = valid.clone();
        let entry = duplicate_in_snapshot["keyedValues"][0].clone();
        duplicate_in_snapshot["keyedValues"]
            .as_array_mut()
            .unwrap()
            .push(entry);
        assert_eq!(
            rescale_snapshots(&[duplicate_in_snapshot], &target)
                .unwrap_err()
                .code,
            "invalid_snapshot"
        );

        // A scoped snapshot whose key is owned by another unit is rejected.
        let old = sharding(8, 2);
        let unit1_key = unique_keys(&[&old])
            .into_iter()
            .find(|key| assign_key(key, &old).unwrap().1 == 1)
            .expect("a key for unit 1");
        let mut unit1 = StateStore::scoped(old, 1).unwrap();
        unit1
            .keyed_put("job/sum", &unit1_key, "sum", json!(1))
            .unwrap();
        let mut wrong_scope = unit1.snapshot();
        wrong_scope["scope"]["unit"] = json!(0);
        assert_eq!(
            rescale_snapshots(&[wrong_scope], &target).unwrap_err().code,
            "invalid_snapshot"
        );
    }
}
