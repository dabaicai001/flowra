//! Keyed state, operator state and event-time timers for the Flowra engine.
//!
//! The store is a deterministic, in-memory state backend. Everything is kept
//! in ordered maps, iteration never depends on hash seeds, and snapshots are
//! canonical JSON documents that can be compared byte-for-byte. Persistence,
//! shared snapshot storage and commit decisions belong to F09; F08 defines the
//! state and timer semantics and the versioned snapshot encoding those later
//! milestones build on.

use super::EngineError;
use super::key::{ShardingSpec, canonical_key, key_group_for};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

pub const STATE_ENCODING: &str = "flowra-state@1";
pub const MAX_STATE_ENTRIES: usize = 65_536;
pub const MAX_STATE_VALUE_BYTES: usize = 64 * 1024;
pub const MAX_KEYED_LIST_ITEMS: usize = 4_096;
pub const MAX_KEYED_MAP_ENTRIES: usize = 4_096;
pub const MAX_OPERATOR_LIST_ITEMS: usize = 4_096;
pub const MAX_STATE_TIMERS: usize = 65_536;
const MAX_STATE_ID_LEN: usize = 160;
const MAX_STATE_NAME_LEN: usize = 64;
const MAX_MAP_KEY_LEN: usize = 128;

/// The unit a [`StateStore`] is allowed to own. Scoped stores enforce that
/// keyed state and timers only touch keys from their own contiguous key-group
/// range. Unscoped stores are used by single-unit reference execution and unit
/// tests.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct UnitScope {
    pub sharding: ShardingSpec,
    pub unit: u8,
}

impl UnitScope {
    pub fn new(sharding: ShardingSpec, unit: u8) -> Result<Self, EngineError> {
        sharding
            .check()
            .map_err(|error| EngineError::new("invalid_scope", error.message))?;
        if unit >= sharding.units {
            return Err(EngineError::new(
                "invalid_scope",
                format!("unit {unit} is outside 0..{}", sharding.units),
            ));
        }
        Ok(Self { sharding, unit })
    }
}

/// One keyed state entry. Ordering uses the canonical encoded key, never the
/// JSON text, so snapshot order is stable across processes and platforms.
#[derive(Clone, Debug)]
struct KeyedKey {
    state_id: String,
    encoded: Vec<u8>,
    key: Value,
    name: String,
}

impl KeyedKey {
    fn new(state_id: &str, encoded: Vec<u8>, key: &Value, name: &str) -> Self {
        Self {
            state_id: state_id.to_owned(),
            encoded,
            key: key.clone(),
            name: name.to_owned(),
        }
    }

    fn order(&self) -> (&str, &[u8], &str) {
        (&self.state_id, &self.encoded, &self.name)
    }
}

impl PartialEq for KeyedKey {
    fn eq(&self, other: &Self) -> bool {
        self.order() == other.order()
    }
}

impl Eq for KeyedKey {}

impl PartialOrd for KeyedKey {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for KeyedKey {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.order().cmp(&other.order())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct TimerKey {
    state_id: String,
    encoded_key: Vec<u8>,
    timestamp_ms: i64,
}

#[derive(Clone, Debug)]
struct TimerEntry {
    key: Value,
    seq: u64,
}

/// A timer emitted when the watermark reaches its timestamp.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FiredTimer {
    pub state_id: String,
    pub key: Value,
    pub timestamp_ms: i64,
}

#[derive(Clone, Debug)]
pub struct StateStore {
    scope: Option<UnitScope>,
    watermark: Option<i64>,
    next_timer_seq: u64,
    keyed_values: BTreeMap<KeyedKey, Value>,
    keyed_lists: BTreeMap<KeyedKey, Vec<Value>>,
    keyed_maps: BTreeMap<KeyedKey, BTreeMap<String, Value>>,
    operator_lists: BTreeMap<(String, String), Vec<Value>>,
    timers: BTreeMap<TimerKey, TimerEntry>,
}

impl StateStore {
    pub fn new() -> Self {
        Self {
            scope: None,
            watermark: None,
            next_timer_seq: 0,
            keyed_values: BTreeMap::new(),
            keyed_lists: BTreeMap::new(),
            keyed_maps: BTreeMap::new(),
            operator_lists: BTreeMap::new(),
            timers: BTreeMap::new(),
        }
    }

    pub fn scoped(sharding: ShardingSpec, unit: u8) -> Result<Self, EngineError> {
        let scope = UnitScope::new(sharding, unit)?;
        let mut store = Self::new();
        store.scope = Some(scope);
        Ok(store)
    }

    pub fn scope(&self) -> Option<&UnitScope> {
        self.scope.as_ref()
    }

    pub fn watermark(&self) -> Option<i64> {
        self.watermark
    }

    fn entry_count(&self) -> usize {
        self.keyed_values.len()
            + self.keyed_lists.len()
            + self.keyed_maps.len()
            + self.operator_lists.len()
            + self.timers.len()
    }

    fn ensure_capacity(&self, replacing_existing: bool) -> Result<(), EngineError> {
        if !replacing_existing && self.entry_count() >= MAX_STATE_ENTRIES {
            return Err(EngineError::new(
                "state_limit_exceeded",
                format!("state holds at most {MAX_STATE_ENTRIES} entries"),
            ));
        }
        Ok(())
    }

    fn encode_key(&self, state_id: &str, key: &Value) -> Result<Vec<u8>, EngineError> {
        ensure_state_id(state_id)?;
        let encoded = canonical_key(key)?;
        if let Some(scope) = &self.scope {
            let key_group = key_group_for(key, &scope.sharding)?;
            if scope.sharding.unit_for_key_group(key_group) != scope.unit {
                return Err(EngineError::new(
                    "state_not_owned",
                    format!(
                        "key group {key_group} is not owned by unit {} of operator {state_id}",
                        scope.unit
                    ),
                ));
            }
        }
        Ok(encoded)
    }

    // ------------------------------------------------------------------
    // Keyed state
    // ------------------------------------------------------------------

    pub fn keyed_get(
        &self,
        state_id: &str,
        key: &Value,
        name: &str,
    ) -> Result<Option<Value>, EngineError> {
        let encoded = self.encode_key(state_id, key)?;
        ensure_state_name(name)?;
        let lookup = KeyedKey::new(state_id, encoded, key, name);
        Ok(self.keyed_values.get(&lookup).cloned())
    }

    pub fn keyed_put(
        &mut self,
        state_id: &str,
        key: &Value,
        name: &str,
        value: Value,
    ) -> Result<(), EngineError> {
        let encoded = self.encode_key(state_id, key)?;
        ensure_state_name(name)?;
        ensure_value_size(&value)?;
        let entry = KeyedKey::new(state_id, encoded, key, name);
        self.ensure_capacity(self.keyed_values.contains_key(&entry))?;
        self.keyed_values.insert(entry, value);
        Ok(())
    }

    /// Remove one keyed value; returns whether it existed.
    pub fn keyed_clear(
        &mut self,
        state_id: &str,
        key: &Value,
        name: &str,
    ) -> Result<bool, EngineError> {
        let encoded = self.encode_key(state_id, key)?;
        ensure_state_name(name)?;
        let lookup = KeyedKey::new(state_id, encoded, key, name);
        Ok(self.keyed_values.remove(&lookup).is_some())
    }

    pub fn keyed_list_get(
        &self,
        state_id: &str,
        key: &Value,
        name: &str,
    ) -> Result<Vec<Value>, EngineError> {
        let encoded = self.encode_key(state_id, key)?;
        ensure_state_name(name)?;
        let lookup = KeyedKey::new(state_id, encoded, key, name);
        Ok(self.keyed_lists.get(&lookup).cloned().unwrap_or_default())
    }

    pub fn keyed_list_add(
        &mut self,
        state_id: &str,
        key: &Value,
        name: &str,
        value: Value,
    ) -> Result<usize, EngineError> {
        let encoded = self.encode_key(state_id, key)?;
        ensure_state_name(name)?;
        ensure_value_size(&value)?;
        let entry = KeyedKey::new(state_id, encoded, key, name);
        let existing = self.keyed_lists.contains_key(&entry);
        self.ensure_capacity(existing)?;
        let list = self.keyed_lists.entry(entry).or_default();
        if list.len() >= MAX_KEYED_LIST_ITEMS {
            return Err(EngineError::new(
                "state_limit_exceeded",
                format!("one keyed list holds at most {MAX_KEYED_LIST_ITEMS} items"),
            ));
        }
        list.push(value);
        Ok(list.len())
    }

    pub fn keyed_list_clear(
        &mut self,
        state_id: &str,
        key: &Value,
        name: &str,
    ) -> Result<bool, EngineError> {
        let encoded = self.encode_key(state_id, key)?;
        ensure_state_name(name)?;
        let lookup = KeyedKey::new(state_id, encoded, key, name);
        Ok(self.keyed_lists.remove(&lookup).is_some())
    }

    pub fn keyed_map_get(
        &self,
        state_id: &str,
        key: &Value,
        name: &str,
        map_key: &str,
    ) -> Result<Option<Value>, EngineError> {
        let encoded = self.encode_key(state_id, key)?;
        ensure_state_name(name)?;
        ensure_map_key(map_key)?;
        let lookup = KeyedKey::new(state_id, encoded, key, name);
        Ok(self
            .keyed_maps
            .get(&lookup)
            .and_then(|map| map.get(map_key))
            .cloned())
    }

    pub fn keyed_map_put(
        &mut self,
        state_id: &str,
        key: &Value,
        name: &str,
        map_key: &str,
        value: Value,
    ) -> Result<(), EngineError> {
        let encoded = self.encode_key(state_id, key)?;
        ensure_state_name(name)?;
        ensure_map_key(map_key)?;
        ensure_value_size(&value)?;
        let entry = KeyedKey::new(state_id, encoded, key, name);
        let existing = self.keyed_maps.contains_key(&entry);
        let replacing = existing
            && self
                .keyed_maps
                .get(&entry)
                .is_some_and(|map| map.contains_key(map_key));
        if !existing {
            self.ensure_capacity(false)?;
        }
        let map = self.keyed_maps.entry(entry).or_default();
        if !replacing && map.len() >= MAX_KEYED_MAP_ENTRIES {
            return Err(EngineError::new(
                "state_limit_exceeded",
                format!("one keyed map holds at most {MAX_KEYED_MAP_ENTRIES} entries"),
            ));
        }
        map.insert(map_key.to_owned(), value);
        Ok(())
    }

    pub fn keyed_map_remove(
        &mut self,
        state_id: &str,
        key: &Value,
        name: &str,
        map_key: &str,
    ) -> Result<Option<Value>, EngineError> {
        let encoded = self.encode_key(state_id, key)?;
        ensure_state_name(name)?;
        ensure_map_key(map_key)?;
        let lookup = KeyedKey::new(state_id, encoded, key, name);
        let Some(map) = self.keyed_maps.get_mut(&lookup) else {
            return Ok(None);
        };
        let removed = map.remove(map_key);
        if map.is_empty() {
            self.keyed_maps.remove(&lookup);
        }
        Ok(removed)
    }

    pub fn keyed_map_entries(
        &self,
        state_id: &str,
        key: &Value,
        name: &str,
    ) -> Result<BTreeMap<String, Value>, EngineError> {
        let encoded = self.encode_key(state_id, key)?;
        ensure_state_name(name)?;
        let lookup = KeyedKey::new(state_id, encoded, key, name);
        Ok(self.keyed_maps.get(&lookup).cloned().unwrap_or_default())
    }

    // ------------------------------------------------------------------
    // Operator (non-keyed) state
    // ------------------------------------------------------------------

    pub fn operator_list(&self, state_id: &str, name: &str) -> Result<&[Value], EngineError> {
        ensure_state_id(state_id)?;
        ensure_state_name(name)?;
        Ok(self
            .operator_lists
            .get(&(state_id.to_owned(), name.to_owned()))
            .map(Vec::as_slice)
            .unwrap_or(&[]))
    }

    pub fn operator_list_add(
        &mut self,
        state_id: &str,
        name: &str,
        value: Value,
    ) -> Result<usize, EngineError> {
        ensure_state_id(state_id)?;
        ensure_state_name(name)?;
        ensure_value_size(&value)?;
        let entry = (state_id.to_owned(), name.to_owned());
        self.ensure_capacity(self.operator_lists.contains_key(&entry))?;
        let list = self.operator_lists.entry(entry).or_default();
        if list.len() >= MAX_OPERATOR_LIST_ITEMS {
            return Err(EngineError::new(
                "state_limit_exceeded",
                format!("one operator list holds at most {MAX_OPERATOR_LIST_ITEMS} items"),
            ));
        }
        list.push(value);
        Ok(list.len())
    }

    pub fn operator_list_update(
        &mut self,
        state_id: &str,
        name: &str,
        index: usize,
        value: Value,
    ) -> Result<(), EngineError> {
        ensure_state_id(state_id)?;
        ensure_state_name(name)?;
        ensure_value_size(&value)?;
        let Some(list) = self
            .operator_lists
            .get_mut(&(state_id.to_owned(), name.to_owned()))
        else {
            return Err(EngineError::new(
                "operator_state_out_of_range",
                format!("operator list {state_id}/{name} has no index {index}"),
            ));
        };
        let Some(slot) = list.get_mut(index) else {
            return Err(EngineError::new(
                "operator_state_out_of_range",
                format!(
                    "operator list {state_id}/{name} has {} items, index {index} is out of range",
                    list.len()
                ),
            ));
        };
        *slot = value;
        Ok(())
    }

    pub fn operator_list_clear(&mut self, state_id: &str, name: &str) -> Result<bool, EngineError> {
        ensure_state_id(state_id)?;
        ensure_state_name(name)?;
        Ok(self
            .operator_lists
            .remove(&(state_id.to_owned(), name.to_owned()))
            .is_some())
    }

    // ------------------------------------------------------------------
    // Event-time timers
    // ------------------------------------------------------------------

    /// Register a keyed event-time timer for `timestamp_ms`. Returns `true` if
    /// a new timer was created and `false` for an already registered timer.
    /// Timers must be strictly after the current watermark.
    pub fn register_event_timer(
        &mut self,
        state_id: &str,
        key: &Value,
        timestamp_ms: i64,
    ) -> Result<bool, EngineError> {
        let encoded_key = self.encode_key(state_id, key)?;
        if let Some(watermark) = self.watermark
            && timestamp_ms <= watermark
        {
            return Err(EngineError::new(
                "timer_in_past",
                format!(
                    "event-time timer {timestamp_ms} is not after the current watermark {watermark}"
                ),
            ));
        }
        let timer_key = TimerKey {
            state_id: state_id.to_owned(),
            encoded_key,
            timestamp_ms,
        };
        if self.timers.contains_key(&timer_key) {
            return Ok(false);
        }
        if self.timers.len() >= MAX_STATE_TIMERS {
            return Err(EngineError::new(
                "state_limit_exceeded",
                format!("state holds at most {MAX_STATE_TIMERS} timers"),
            ));
        }
        self.ensure_capacity(false)?;
        let seq = self.next_timer_seq;
        self.next_timer_seq = self
            .next_timer_seq
            .checked_add(1)
            .ok_or_else(|| EngineError::new("state_limit_exceeded", "timer sequence overflow"))?;
        self.timers.insert(
            timer_key,
            TimerEntry {
                key: key.clone(),
                seq,
            },
        );
        Ok(true)
    }

    pub fn delete_event_timer(
        &mut self,
        state_id: &str,
        key: &Value,
        timestamp_ms: i64,
    ) -> Result<bool, EngineError> {
        let encoded_key = self.encode_key(state_id, key)?;
        let timer_key = TimerKey {
            state_id: state_id.to_owned(),
            encoded_key,
            timestamp_ms,
        };
        Ok(self.timers.remove(&timer_key).is_some())
    }

    /// Monotonically advance the event-time watermark and return every due
    /// timer ordered by `(timestamp, registration sequence)`. Fired timers are
    /// removed; re-registering the same timer later creates a new timer.
    pub fn advance_watermark(&mut self, timestamp_ms: i64) -> Result<Vec<FiredTimer>, EngineError> {
        if let Some(current) = self.watermark
            && timestamp_ms < current
        {
            return Err(EngineError::new(
                "watermark_regression",
                format!("watermark {timestamp_ms} is behind the current watermark {current}"),
            ));
        }
        self.watermark = Some(timestamp_ms);
        let mut due: Vec<(i64, u64, TimerKey, Value)> = Vec::new();
        for (timer_key, entry) in &self.timers {
            if timer_key.timestamp_ms <= timestamp_ms {
                due.push((
                    timer_key.timestamp_ms,
                    entry.seq,
                    timer_key.clone(),
                    entry.key.clone(),
                ));
            }
        }
        due.sort_by_key(|timer| (timer.0, timer.1));
        let mut fired = Vec::with_capacity(due.len());
        for (_, _, timer_key, key) in due {
            self.timers.remove(&timer_key);
            fired.push(FiredTimer {
                state_id: timer_key.state_id,
                key,
                timestamp_ms: timer_key.timestamp_ms,
            });
        }
        Ok(fired)
    }

    // ------------------------------------------------------------------
    // Snapshot and restore
    // ------------------------------------------------------------------

    pub fn snapshot(&self) -> Value {
        let snapshot = StateSnapshot {
            encoding: STATE_ENCODING.to_owned(),
            scope: self.scope.clone(),
            watermark: self.watermark,
            next_timer_seq: self.next_timer_seq,
            keyed_values: self
                .keyed_values
                .iter()
                .map(|(key, value)| KeyedValueSnapshot {
                    state_id: key.state_id.clone(),
                    key: key.key.clone(),
                    name: key.name.clone(),
                    value: value.clone(),
                })
                .collect(),
            keyed_lists: self
                .keyed_lists
                .iter()
                .map(|(key, values)| KeyedListSnapshot {
                    state_id: key.state_id.clone(),
                    key: key.key.clone(),
                    name: key.name.clone(),
                    values: values.clone(),
                })
                .collect(),
            keyed_maps: self
                .keyed_maps
                .iter()
                .map(|(key, map)| KeyedMapSnapshot {
                    state_id: key.state_id.clone(),
                    key: key.key.clone(),
                    name: key.name.clone(),
                    entries: map
                        .iter()
                        .map(|(map_key, value)| KeyedMapEntrySnapshot {
                            map_key: map_key.clone(),
                            value: value.clone(),
                        })
                        .collect(),
                })
                .collect(),
            operator_lists: self
                .operator_lists
                .iter()
                .map(|((state_id, name), values)| OperatorListSnapshot {
                    state_id: state_id.clone(),
                    name: name.clone(),
                    values: values.clone(),
                })
                .collect(),
            timers: self
                .timers
                .iter()
                .map(|(timer_key, entry)| TimerSnapshot {
                    state_id: timer_key.state_id.clone(),
                    key: entry.key.clone(),
                    timestamp_ms: timer_key.timestamp_ms,
                    seq: entry.seq,
                })
                .collect(),
        };
        serde_json::to_value(snapshot).expect("state snapshot is JSON serializable")
    }

    pub fn snapshot_digest(&self) -> String {
        let bytes =
            serde_json::to_vec(&self.snapshot()).expect("state snapshot is JSON serializable");
        let digest = Sha256::digest(&bytes);
        let mut out = String::with_capacity(64);
        for byte in digest {
            out.push_str(&format!("{byte:02x}"));
        }
        out
    }

    /// Strictly decode a snapshot. Unknown fields, unknown encodings, invalid
    /// keys, duplicate entries, timers at or before the watermark and scope
    /// violations are rejected instead of being repaired silently.
    pub fn restore(value: &Value) -> Result<Self, EngineError> {
        if let Some(encoding) = value.get("encoding").and_then(Value::as_str)
            && encoding != STATE_ENCODING
        {
            return Err(EngineError::new(
                "unsupported_state_encoding",
                format!("state encoding '{encoding}' is not supported; expected {STATE_ENCODING}"),
            ));
        }
        let snapshot: StateSnapshot = serde_json::from_value(value.clone()).map_err(|_| {
            EngineError::new(
                "invalid_snapshot",
                format!("state snapshot does not match {STATE_ENCODING}"),
            )
        })?;
        if snapshot.encoding != STATE_ENCODING {
            return Err(EngineError::new(
                "unsupported_state_encoding",
                format!(
                    "state encoding '{}' is not supported; expected {STATE_ENCODING}",
                    snapshot.encoding
                ),
            ));
        }
        let mut store = Self {
            scope: snapshot.scope,
            watermark: snapshot.watermark,
            next_timer_seq: snapshot.next_timer_seq,
            keyed_values: BTreeMap::new(),
            keyed_lists: BTreeMap::new(),
            keyed_maps: BTreeMap::new(),
            operator_lists: BTreeMap::new(),
            timers: BTreeMap::new(),
        };
        if let Some(scope) = &store.scope {
            scope
                .sharding
                .check()
                .map_err(|error| EngineError::new("invalid_snapshot", error.message))?;
            if scope.unit >= scope.sharding.units {
                return Err(EngineError::new(
                    "invalid_snapshot",
                    "snapshot scope unit is outside the sharding layout",
                ));
            }
        }
        for entry in snapshot.keyed_values {
            let encoded = store
                .encode_key(&entry.state_id, &entry.key)
                .map_err(snapshot_entry_error)?;
            let key = KeyedKey::new(&entry.state_id, encoded, &entry.key, &entry.name);
            if store.keyed_values.contains_key(&key) {
                return Err(duplicate_snapshot_entry(&entry.state_id, &entry.name));
            }
            store
                .keyed_put(&entry.state_id, &entry.key, &entry.name, entry.value)
                .map_err(snapshot_entry_error)?;
        }
        for entry in snapshot.keyed_lists {
            let encoded = store
                .encode_key(&entry.state_id, &entry.key)
                .map_err(snapshot_entry_error)?;
            let key = KeyedKey::new(&entry.state_id, encoded, &entry.key, &entry.name);
            if store.keyed_lists.contains_key(&key) {
                return Err(duplicate_snapshot_entry(&entry.state_id, &entry.name));
            }
            if entry.values.is_empty() {
                return Err(EngineError::new(
                    "invalid_snapshot",
                    "keyed list entries must not be empty",
                ));
            }
            for value in entry.values {
                store
                    .keyed_list_add(&entry.state_id, &entry.key, &entry.name, value)
                    .map_err(snapshot_entry_error)?;
            }
        }
        for entry in snapshot.keyed_maps {
            let encoded = store
                .encode_key(&entry.state_id, &entry.key)
                .map_err(snapshot_entry_error)?;
            let key = KeyedKey::new(&entry.state_id, encoded, &entry.key, &entry.name);
            if store.keyed_maps.contains_key(&key) {
                return Err(duplicate_snapshot_entry(&entry.state_id, &entry.name));
            }
            if entry.entries.is_empty() {
                return Err(EngineError::new(
                    "invalid_snapshot",
                    "keyed map entries must not be empty",
                ));
            }
            for item in entry.entries {
                store
                    .keyed_map_put(
                        &entry.state_id,
                        &entry.key,
                        &entry.name,
                        &item.map_key,
                        item.value,
                    )
                    .map_err(snapshot_entry_error)?;
            }
        }
        for entry in snapshot.operator_lists {
            if entry.values.is_empty() {
                return Err(EngineError::new(
                    "invalid_snapshot",
                    "operator list entries must not be empty",
                ));
            }
            let exists = !store
                .operator_list(&entry.state_id, &entry.name)
                .map_err(snapshot_entry_error)?
                .is_empty();
            if exists {
                return Err(duplicate_snapshot_entry(&entry.state_id, &entry.name));
            }
            for value in entry.values {
                store
                    .operator_list_add(&entry.state_id, &entry.name, value)
                    .map_err(snapshot_entry_error)?;
            }
        }
        let mut seen_seq = BTreeSet::new();
        for timer in snapshot.timers {
            if timer.seq >= snapshot.next_timer_seq || !seen_seq.insert(timer.seq) {
                return Err(EngineError::new(
                    "invalid_snapshot",
                    "timer sequence numbers must be unique and below nextTimerSeq",
                ));
            }
            if let Some(watermark) = store.watermark
                && timer.timestamp_ms <= watermark
            {
                return Err(EngineError::new(
                    "invalid_snapshot",
                    "snapshot contains a timer at or before its watermark",
                ));
            }
            let encoded_key = store
                .encode_key(&timer.state_id, &timer.key)
                .map_err(snapshot_entry_error)?;
            let timer_key = TimerKey {
                state_id: timer.state_id,
                encoded_key,
                timestamp_ms: timer.timestamp_ms,
            };
            if store.timers.contains_key(&timer_key) {
                return Err(EngineError::new(
                    "invalid_snapshot",
                    "snapshot contains a duplicate timer",
                ));
            }
            if store.timers.len() >= MAX_STATE_TIMERS {
                return Err(EngineError::new(
                    "invalid_snapshot",
                    "snapshot holds more timers than the state limit",
                ));
            }
            store.timers.insert(
                timer_key,
                TimerEntry {
                    key: timer.key,
                    seq: timer.seq,
                },
            );
        }
        Ok(store)
    }

    /// Restore a snapshot that must have been written for exactly `scope`.
    pub fn restore_scoped(value: &Value, scope: &UnitScope) -> Result<Self, EngineError> {
        let store = Self::restore(value)?;
        if store.scope.as_ref() != Some(scope) {
            return Err(EngineError::new(
                "state_scope_mismatch",
                "state snapshot was written for a different unit scope",
            ));
        }
        Ok(store)
    }
}

impl Default for StateStore {
    fn default() -> Self {
        Self::new()
    }
}

fn snapshot_entry_error(error: EngineError) -> EngineError {
    EngineError::new("invalid_snapshot", error.message)
}

fn duplicate_snapshot_entry(state_id: &str, name: &str) -> EngineError {
    EngineError::new(
        "invalid_snapshot",
        format!("snapshot contains duplicate state entry {state_id}/{name}"),
    )
}

fn ensure_state_id(state_id: &str) -> Result<(), EngineError> {
    let valid = !state_id.is_empty()
        && state_id.len() <= MAX_STATE_ID_LEN
        && state_id.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'/' | b'_' | b'-' | b'.' | b':')
        });
    if valid {
        Ok(())
    } else {
        Err(EngineError::new(
            "invalid_state_id",
            "state identity must be 1-160 characters of ASCII letters, digits or / _ - . :",
        ))
    }
}

fn ensure_state_name(name: &str) -> Result<(), EngineError> {
    let valid = !name.is_empty()
        && name.len() <= MAX_STATE_NAME_LEN
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'));
    if valid {
        Ok(())
    } else {
        Err(EngineError::new(
            "invalid_state_name",
            "state name must be 1-64 characters of ASCII letters, digits or _ - .",
        ))
    }
}

fn ensure_map_key(map_key: &str) -> Result<(), EngineError> {
    let valid = !map_key.is_empty()
        && map_key.len() <= MAX_MAP_KEY_LEN
        && !map_key.chars().any(char::is_control);
    if valid {
        Ok(())
    } else {
        Err(EngineError::new(
            "invalid_map_key",
            "map state keys must be 1-128 characters without control characters",
        ))
    }
}

fn ensure_value_size(value: &Value) -> Result<(), EngineError> {
    let bytes = serde_json::to_vec(value).map_err(|_| {
        EngineError::new(
            "invalid_state_value",
            "state value is not JSON serializable",
        )
    })?;
    if bytes.len() > MAX_STATE_VALUE_BYTES {
        return Err(EngineError::new(
            "state_value_too_large",
            format!("state values are limited to {MAX_STATE_VALUE_BYTES} bytes of JSON"),
        ));
    }
    Ok(())
}

// Snapshot DTOs. Field order is the serialized order; object keys are sorted
// by serde_json's ordered map as well, so snapshots are byte-stable.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct StateSnapshot {
    encoding: String,
    scope: Option<UnitScope>,
    watermark: Option<i64>,
    next_timer_seq: u64,
    keyed_values: Vec<KeyedValueSnapshot>,
    keyed_lists: Vec<KeyedListSnapshot>,
    keyed_maps: Vec<KeyedMapSnapshot>,
    operator_lists: Vec<OperatorListSnapshot>,
    timers: Vec<TimerSnapshot>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct KeyedValueSnapshot {
    state_id: String,
    key: Value,
    name: String,
    value: Value,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct KeyedListSnapshot {
    state_id: String,
    key: Value,
    name: String,
    values: Vec<Value>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct KeyedMapSnapshot {
    state_id: String,
    key: Value,
    name: String,
    entries: Vec<KeyedMapEntrySnapshot>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct KeyedMapEntrySnapshot {
    map_key: String,
    value: Value,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct OperatorListSnapshot {
    state_id: String,
    name: String,
    values: Vec<Value>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct TimerSnapshot {
    state_id: String,
    key: Value,
    timestamp_ms: i64,
    seq: u64,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::key::assign_key;
    use serde_json::json;

    const OP_A: &str = "orders/agg";
    const OP_B: &str = "orders/other";

    #[test]
    fn keyed_state_is_isolated_by_operator_key_and_name() {
        let mut store = StateStore::new();
        let east = json!({"region": "east"});
        let west = json!({"region": "west"});
        assert_eq!(store.keyed_get(OP_A, &east, "sum").unwrap(), None);
        store.keyed_put(OP_A, &east, "sum", json!(100)).unwrap();
        store.keyed_put(OP_A, &west, "sum", json!(0)).unwrap();
        store.keyed_put(OP_A, &east, "count", json!(2)).unwrap();
        store.keyed_put(OP_B, &east, "sum", json!(-1)).unwrap();
        assert_eq!(
            store.keyed_get(OP_A, &east, "sum").unwrap(),
            Some(json!(100))
        );
        assert_eq!(store.keyed_get(OP_A, &west, "sum").unwrap(), Some(json!(0)));
        assert_eq!(
            store.keyed_get(OP_A, &east, "count").unwrap(),
            Some(json!(2))
        );
        assert_eq!(
            store.keyed_get(OP_B, &east, "sum").unwrap(),
            Some(json!(-1))
        );
        assert!(store.keyed_clear(OP_A, &east, "sum").unwrap());
        assert!(!store.keyed_clear(OP_A, &east, "sum").unwrap());
        assert_eq!(store.keyed_get(OP_A, &east, "sum").unwrap(), None);
        assert_eq!(store.keyed_get(OP_A, &west, "sum").unwrap(), Some(json!(0)));

        // Keyed lists append in order and are independent per key.
        assert!(
            store
                .keyed_list_get(OP_A, &east, "history")
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            store
                .keyed_list_add(OP_A, &east, "history", json!("a"))
                .unwrap(),
            1
        );
        assert_eq!(
            store
                .keyed_list_add(OP_A, &east, "history", json!("b"))
                .unwrap(),
            2
        );
        assert!(
            store
                .keyed_list_get(OP_A, &west, "history")
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            store.keyed_list_get(OP_A, &east, "history").unwrap(),
            vec![json!("a"), json!("b")]
        );
        assert!(store.keyed_list_clear(OP_A, &east, "history").unwrap());
        assert!(
            store
                .keyed_list_get(OP_A, &east, "history")
                .unwrap()
                .is_empty()
        );

        // Keyed maps preserve deterministic ordered iteration.
        for (key, value) in [("z", 1), ("a", 2), ("m", 3)] {
            store
                .keyed_map_put(OP_A, &east, "windows", key, json!(value))
                .unwrap();
        }
        assert_eq!(
            store.keyed_map_get(OP_A, &east, "windows", "a").unwrap(),
            Some(json!(2))
        );
        let entries = store.keyed_map_entries(OP_A, &east, "windows").unwrap();
        assert_eq!(entries.keys().cloned().collect::<Vec<_>>(), ["a", "m", "z"]);
        assert_eq!(
            store.keyed_map_remove(OP_A, &east, "windows", "m").unwrap(),
            Some(json!(3))
        );
        assert_eq!(
            store.keyed_map_get(OP_A, &east, "windows", "m").unwrap(),
            None
        );
        assert_eq!(
            store.keyed_map_remove(OP_A, &east, "windows", "m").unwrap(),
            None
        );
        assert!(
            store
                .keyed_map_entries(OP_A, &east, "windows")
                .unwrap()
                .contains_key("z")
        );
    }

    #[test]
    fn state_bounds_and_names_are_enforced() {
        let mut store = StateStore::new();
        let key = json!(1);
        for (state_id, name, code) in [
            ("", "sum", "invalid_state_id"),
            ("bad id", "sum", "invalid_state_id"),
            (OP_A, "", "invalid_state_name"),
            (OP_A, "bad name", "invalid_state_name"),
        ] {
            assert_eq!(
                store
                    .keyed_put(state_id, &key, name, json!(1))
                    .unwrap_err()
                    .code,
                code
            );
        }
        assert_eq!(
            store
                .keyed_put(OP_A, &json!(1.5), "sum", json!(1))
                .unwrap_err()
                .code,
            "invalid_key"
        );
        assert_eq!(
            store
                .keyed_put(OP_A, &key, "big", json!("x".repeat(MAX_STATE_VALUE_BYTES)))
                .unwrap_err()
                .code,
            "state_value_too_large"
        );
        assert_eq!(
            store
                .keyed_map_put(OP_A, &key, "windows", "", json!(1))
                .unwrap_err()
                .code,
            "invalid_map_key"
        );
        // Updating an existing entry is allowed even at the map limit; adding
        // another entry is rejected without partial writes.
        for index in 0..MAX_KEYED_MAP_ENTRIES {
            store
                .keyed_map_put(OP_A, &key, "windows", &format!("k{index}"), json!(index))
                .unwrap();
        }
        assert_eq!(
            store
                .keyed_map_put(OP_A, &key, "windows", "extra", json!(1))
                .unwrap_err()
                .code,
            "state_limit_exceeded"
        );
        store
            .keyed_map_put(OP_A, &key, "windows", "k0", json!(9))
            .unwrap();
        assert_eq!(
            store.keyed_map_get(OP_A, &key, "windows", "k0").unwrap(),
            Some(json!(9))
        );
        assert_eq!(
            store
                .keyed_map_entries(OP_A, &key, "windows")
                .unwrap()
                .len(),
            MAX_KEYED_MAP_ENTRIES
        );

        let mut bounded = StateStore::new();
        for index in 0..MAX_OPERATOR_LIST_ITEMS {
            bounded
                .operator_list_add(OP_A, "sources", json!(index))
                .unwrap();
        }
        assert_eq!(
            bounded
                .operator_list_add(OP_A, "sources", json!(1))
                .unwrap_err()
                .code,
            "state_limit_exceeded"
        );
        bounded
            .operator_list_update(OP_A, "sources", 0, json!("updated"))
            .unwrap();
        assert_eq!(
            bounded.operator_list(OP_A, "sources").unwrap()[0],
            json!("updated")
        );
        assert_eq!(
            bounded
                .operator_list_update(OP_A, "sources", MAX_OPERATOR_LIST_ITEMS, json!(1))
                .unwrap_err()
                .code,
            "operator_state_out_of_range"
        );
        assert_eq!(
            bounded
                .operator_list_update(OP_A, "missing", 0, json!(1))
                .unwrap_err()
                .code,
            "operator_state_out_of_range"
        );
        assert!(bounded.operator_list_clear(OP_A, "sources").unwrap());
        assert!(bounded.operator_list(OP_A, "sources").unwrap().is_empty());
    }

    #[test]
    fn operator_state_is_non_keyed_and_independent_of_keyed_state() {
        let mut store = StateStore::new();
        assert!(store.operator_list(OP_A, "offsets").unwrap().is_empty());
        store
            .operator_list_add(OP_A, "offsets", json!({"partition": 0, "offset": 10}))
            .unwrap();
        store
            .operator_list_add(OP_A, "offsets", json!({"partition": 1, "offset": 20}))
            .unwrap();
        store
            .operator_list_add(OP_B, "offsets", json!({"partition": 0, "offset": 0}))
            .unwrap();
        let offsets = store.operator_list(OP_A, "offsets").unwrap();
        assert_eq!(offsets.len(), 2);
        assert_eq!(offsets[1]["offset"], json!(20));
        assert_eq!(
            store.operator_list(OP_B, "offsets").unwrap()[0]["offset"],
            json!(0)
        );
        // Operator state is not reachable through the keyed API and vice versa.
        assert_eq!(store.keyed_get(OP_A, &json!(0), "offsets").unwrap(), None);
        assert!(store.operator_list(OP_A, "sum").unwrap().is_empty());
    }

    #[test]
    fn timers_fire_in_timestamp_then_registration_order() {
        let mut store = StateStore::new();
        let b = json!({"region": "b"});
        let a = json!({"region": "a"});
        assert!(store.register_event_timer(OP_A, &b, 200).unwrap());
        assert!(store.register_event_timer(OP_A, &a, 200).unwrap());
        assert!(store.register_event_timer(OP_A, &a, 100).unwrap());
        assert!(!store.register_event_timer(OP_A, &a, 200).unwrap());
        assert!(store.register_event_timer(OP_B, &a, 150).unwrap());
        assert!(store.register_event_timer(OP_A, &a, 300).unwrap());
        assert!(store.delete_event_timer(OP_A, &a, 300).unwrap());
        assert!(!store.delete_event_timer(OP_A, &a, 300).unwrap());
        assert_eq!(store.watermark(), None);

        // Watermark 150 fires only the 100 ms timer; the 150 ms timer is due too.
        let fired = store.advance_watermark(150).unwrap();
        assert_eq!(
            fired,
            vec![
                FiredTimer {
                    state_id: OP_A.into(),
                    key: a.clone(),
                    timestamp_ms: 100
                },
                FiredTimer {
                    state_id: OP_B.into(),
                    key: a.clone(),
                    timestamp_ms: 150
                },
            ]
        );
        assert_eq!(store.watermark(), Some(150));
        assert!(store.advance_watermark(150).unwrap().is_empty());
        // Timers at or before the watermark can no longer be registered.
        assert_eq!(
            store.register_event_timer(OP_A, &a, 150).unwrap_err().code,
            "timer_in_past"
        );
        // Due timers fire by timestamp, equal timestamps by registration order.
        let fired = store.advance_watermark(200).unwrap();
        assert_eq!(
            fired
                .iter()
                .map(|timer| (timer.key.clone(), timer.timestamp_ms))
                .collect::<Vec<_>>(),
            vec![(b.clone(), 200), (a, 200)]
        );
        assert!(store.advance_watermark(250).unwrap().is_empty());
        // Watermarks never move backwards.
        assert_eq!(
            store.advance_watermark(249).unwrap_err().code,
            "watermark_regression"
        );
        assert_eq!(store.watermark(), Some(250));
        // A timer registered after the watermark for a later instant fires once.
        assert!(store.register_event_timer(OP_A, &b, 400).unwrap());
        assert!(store.advance_watermark(400).unwrap().len() == 1);
        assert!(store.advance_watermark(500).unwrap().is_empty());
    }

    #[test]
    fn snapshot_round_trip_is_deterministic_and_strict() {
        let build = || {
            let mut store = StateStore::new();
            let key = json!({"region": "east", "id": 7});
            store.keyed_put(OP_A, &key, "sum", json!(100)).unwrap();
            store
                .keyed_list_add(OP_A, &key, "history", json!({"amount": 100}))
                .unwrap();
            store
                .keyed_list_add(OP_A, &key, "history", json!({"amount": 80}))
                .unwrap();
            store
                .keyed_map_put(OP_A, &key, "windows", "60000", json!(100))
                .unwrap();
            store
                .keyed_map_put(OP_A, &key, "windows", "120000", json!(20))
                .unwrap();
            store
                .operator_list_add(OP_A, "offsets", json!({"partition": 0, "offset": 5}))
                .unwrap();
            store
                .operator_list_add(OP_A, "offsets", json!({"partition": 1, "offset": 9}))
                .unwrap();
            store.register_event_timer(OP_A, &key, 60000).unwrap();
            store.register_event_timer(OP_A, &key, 60000).unwrap();
            store
                .register_event_timer(OP_A, &json!("z"), 30000)
                .unwrap();
            store.advance_watermark(30000).unwrap();
            store
                .keyed_put(OP_B, &json!("z"), "count", json!(1))
                .unwrap();
            store.register_event_timer(OP_B, &key, 45000).unwrap();
            store
        };
        let first = build();
        let second = build();
        let snapshot = first.snapshot();
        assert_eq!(snapshot["encoding"], STATE_ENCODING);
        assert_eq!(snapshot, second.snapshot());
        assert_eq!(first.snapshot_digest(), second.snapshot_digest());
        assert_eq!(
            serde_json::to_vec(&snapshot).unwrap(),
            serde_json::to_vec(&second.snapshot()).unwrap()
        );
        // Snapshot entries are canonically ordered by state identity and key.
        let values = snapshot["keyedValues"].as_array().unwrap();
        assert_eq!(values.len(), 2);
        assert_eq!(values[0]["stateId"], OP_A);
        assert_eq!(values[1]["stateId"], OP_B);
        assert_eq!(snapshot["timers"].as_array().unwrap().len(), 2);

        let mut restored = StateStore::restore(&snapshot).unwrap();
        assert_eq!(restored.snapshot(), snapshot);
        assert_eq!(restored.snapshot_digest(), first.snapshot_digest());
        assert_eq!(restored.watermark(), Some(30000));
        // Restored timers keep firing order and sequence numbers: the 45 s timer
        // (registered last overall) fires after the earlier 60 s timers.
        let fired = restored.advance_watermark(45000).unwrap();
        assert_eq!(fired.len(), 1);
        assert_eq!(fired[0].timestamp_ms, 45000);
        assert_eq!(fired[0].state_id, OP_B);
        let fired = restored.advance_watermark(60000).unwrap();
        assert_eq!(fired.len(), 1);
        assert_eq!(fired[0].timestamp_ms, 60000);
        assert_eq!(
            restored
                .keyed_get(OP_A, &json!({"region": "east", "id": 7}), "sum")
                .unwrap(),
            Some(json!(100))
        );
        assert_eq!(
            restored
                .keyed_map_entries(OP_A, &json!({"region": "east", "id": 7}), "windows")
                .unwrap()
                .len(),
            2
        );
        assert_eq!(
            restored.operator_list(OP_A, "offsets").unwrap(),
            &[
                json!({"partition": 0, "offset": 5}),
                json!({"partition": 1, "offset": 9})
            ]
        );

        // Wrong encodings and malformed documents are rejected, not repaired.
        let mut wrong = snapshot.clone();
        wrong["encoding"] = json!("flowra-state@2");
        assert_eq!(
            StateStore::restore(&wrong).unwrap_err().code,
            "unsupported_state_encoding"
        );
        let mut missing = snapshot.clone();
        missing["encoding"] = json!("");
        assert_eq!(
            StateStore::restore(&missing).unwrap_err().code,
            "unsupported_state_encoding"
        );
        let mut unknown = snapshot.clone();
        unknown["extra"] = json!(true);
        assert_eq!(
            StateStore::restore(&unknown).unwrap_err().code,
            "invalid_snapshot"
        );
        let mut duplicate = snapshot.clone();
        let copy = duplicate["keyedValues"][0].clone();
        duplicate["keyedValues"].as_array_mut().unwrap().push(copy);
        assert_eq!(
            StateStore::restore(&duplicate).unwrap_err().code,
            "invalid_snapshot"
        );
        let mut duplicate_timer = snapshot.clone();
        let copy = duplicate_timer["timers"][0].clone();
        duplicate_timer["timers"].as_array_mut().unwrap().push(copy);
        assert_eq!(
            StateStore::restore(&duplicate_timer).unwrap_err().code,
            "invalid_snapshot"
        );
        let mut past_timer = snapshot.clone();
        past_timer["timers"][0]["timestampMs"] = json!(30000);
        assert_eq!(
            StateStore::restore(&past_timer).unwrap_err().code,
            "invalid_snapshot"
        );
        let mut bad_key = snapshot.clone();
        bad_key["keyedValues"][0]["key"] = json!(1.5);
        assert_eq!(
            StateStore::restore(&bad_key).unwrap_err().code,
            "invalid_snapshot"
        );
        let mut bad_seq = snapshot.clone();
        bad_seq["timers"][0]["seq"] = json!(99);
        assert_eq!(
            StateStore::restore(&bad_seq).unwrap_err().code,
            "invalid_snapshot"
        );
        let mut zero_seq = snapshot.clone();
        zero_seq["nextTimerSeq"] = json!(0);
        assert_eq!(
            StateStore::restore(&zero_seq).unwrap_err().code,
            "invalid_snapshot"
        );
    }

    #[test]
    fn scoped_store_only_touches_keys_owned_by_its_unit() {
        let mut sharding = ShardingSpec::default_spec();
        sharding.key_groups = 8;
        sharding.units = 2;
        let mut owned = Vec::new();
        let mut foreign = Vec::new();
        for candidate in 0..1000 {
            let key = json!({"id": candidate});
            let (_, unit) = assign_key(&key, &sharding).unwrap();
            if unit == 0 && owned.len() < 3 {
                owned.push(key.clone());
            }
            if unit == 1 && foreign.len() < 3 {
                foreign.push(key);
            }
        }
        assert_eq!(owned.len(), 3);
        assert_eq!(foreign.len(), 3);
        let scope = UnitScope::new(sharding.clone(), 0).unwrap();
        let mut store = StateStore::scoped(sharding.clone(), 0).unwrap();
        for key in &owned {
            store.keyed_put(OP_A, key, "sum", json!(1)).unwrap();
            assert!(store.register_event_timer(OP_A, key, 1000).unwrap());
        }
        for key in &foreign {
            assert_eq!(
                store
                    .keyed_put(OP_A, key, "sum", json!(1))
                    .unwrap_err()
                    .code,
                "state_not_owned"
            );
            assert_eq!(
                store.keyed_get(OP_A, key, "sum").unwrap_err().code,
                "state_not_owned"
            );
            assert_eq!(
                store
                    .register_event_timer(OP_A, key, 1000)
                    .unwrap_err()
                    .code,
                "state_not_owned"
            );
        }
        // Operator state is not keyed and remains accessible.
        store.operator_list_add(OP_A, "offsets", json!(1)).unwrap();
        // Timers only fire for owned keys; firing keeps the stored key value.
        let fired = store.advance_watermark(1000).unwrap();
        assert_eq!(fired.len(), owned.len());
        assert!(fired.iter().all(|timer| owned.contains(&timer.key)));

        let snapshot = store.snapshot();
        let restored = StateStore::restore_scoped(&snapshot, &scope).unwrap();
        assert_eq!(restored.snapshot(), snapshot);
        assert_eq!(restored.scope(), Some(&scope));
        let other = UnitScope::new(sharding.clone(), 1).unwrap();
        assert_eq!(
            StateStore::restore_scoped(&snapshot, &other)
                .unwrap_err()
                .code,
            "state_scope_mismatch"
        );
        let mut tampered = snapshot.clone();
        let foreign_key = foreign[0].clone();
        tampered["keyedValues"][0]["key"] = foreign_key;
        assert_eq!(
            StateStore::restore(&tampered).unwrap_err().code,
            "invalid_snapshot"
        );
        assert_eq!(
            UnitScope::new(sharding.clone(), 2).unwrap_err().code,
            "invalid_scope"
        );
        let mut bad = sharding;
        bad.algorithm = "unknown".into();
        assert_eq!(UnitScope::new(bad, 0).unwrap_err().code, "invalid_scope");
    }
}
