//! Bounded CDC aggregation. The WASM adapter runs one finite input on a Worker.
//! Long-lived callers checkpoint the engine together with their source positions.
use flowra_plugin_sdk::{PluginError, Request};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

type Result<T> = std::result::Result<T, &'static str>;
const MAX_ROWS: usize = 4096;
const MAX_RESULTS: usize = 1024;
const DAY: i64 = 86_400_000;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Window {
    Changes,
    Tumbling,
    Sliding,
    Session,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Plan {
    pub key: String,
    pub group: String,
    pub value: String,
    pub time: String,
    pub window: Window,
    pub size: i64,
    pub step: i64,
    pub lateness: i64,
    pub partitions: usize,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Clock {
    high: Option<i64>,
    idle: bool,
    ended: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Row {
    group: String,
    amount: i64,
    ts: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Engine {
    plan: Plan,
    clocks: Vec<Clock>,
    watermark: Option<i64>,
    rows: BTreeMap<String, Row>,
}

fn scalar(v: &Value) -> Result<String> {
    if !(v.is_i64() || v.as_str().is_some_and(|s| !s.is_empty() && s.len() <= 128)) {
        return Err("invalid_key");
    }
    Ok(v.to_string())
}

impl Plan {
    fn read(&self, image: &Value) -> Result<(String, Row)> {
        let ts = if self.window == Window::Changes {
            0
        } else {
            image[&self.time].as_i64().ok_or("invalid_time")?
        };
        if !(i64::MIN + 3 * DAY..=i64::MAX - 3 * DAY).contains(&ts) {
            return Err("invalid_time");
        }
        Ok((
            scalar(&image[&self.key])?,
            Row {
                group: scalar(&image[&self.group])?,
                amount: image[&self.value].as_i64().ok_or("invalid_value")?,
                ts,
            },
        ))
    }

    fn spans(&self, ts: i64) -> impl Iterator<Item = (i64, i64)> + '_ {
        let step = if self.window == Window::Sliding {
            self.step
        } else {
            self.size
        };
        let first = if self.window == Window::Session {
            ts
        } else {
            ts.div_euclid(step) * step
        };
        (0..=(self.size - 1) / step)
            .map(move |i| first - i * step)
            .take_while(move |start| *start + self.size > ts)
            .map(|start| (start, start + self.size))
    }
}

impl Engine {
    pub fn new(plan: Plan) -> Result<Self> {
        if !(1..=64).contains(&plan.partitions)
            || !(1..=DAY).contains(&plan.size)
            || !(1..=DAY).contains(&plan.step)
            || !(0..=DAY).contains(&plan.lateness)
            || (plan.window == Window::Sliding
                && (plan.step > plan.size || plan.size > plan.step * 16))
            || [&plan.key, &plan.group, &plan.value, &plan.time]
                .iter()
                .any(|s| s.is_empty() || s.len() > 64)
            || matches!(plan.group.as_str(), "sum" | "windowStart" | "windowEnd")
        {
            return Err("invalid_config");
        }
        Ok(Self {
            clocks: vec![Clock::default(); plan.partitions],
            plan,
            watermark: None,
            rows: BTreeMap::new(),
        })
    }

    /// All or nothing. An error never consumes part of a transaction.
    pub fn apply(
        &mut self,
        batch: &[Value],
    ) -> std::result::Result<Vec<Value>, (usize, &'static str)> {
        if batch.len() > MAX_RESULTS {
            return Err((0, "batch_limit"));
        }
        let mut next = self.clone();
        let mut out = Vec::new();
        for (idx, event) in batch.iter().enumerate() {
            next.step(event, &mut out).map_err(|code| (idx, code))?;
            if next.rows.len() > MAX_ROWS || out.len() > MAX_RESULTS {
                return Err((idx, "capacity_exceeded"));
            }
        }
        *self = next;
        Ok(out)
    }

    fn step(&mut self, v: &Value, out: &mut Vec<Value>) -> Result<()> {
        let obj = v.as_object().ok_or("invalid_record")?;
        let partition = match obj.get("partition") {
            None if self.clocks.len() == 1 => 0,
            Some(n) => n
                .as_u64()
                .and_then(|n| usize::try_from(n).ok())
                .ok_or("invalid_partition")?,
            _ => return Err("invalid_partition"),
        };
        let clock = self.clocks.get_mut(partition).ok_or("invalid_partition")?;
        if clock.ended {
            return Err("partition_ended");
        }
        let op = obj
            .get("op")
            .map_or(Some("change"), Value::as_str)
            .ok_or("invalid_operation")?;
        if obj.keys().any(|k| {
            !matches!(k.as_str(), "partition" | "op")
                && !matches!(
                    (op, k.as_str()),
                    ("change", "before" | "after") | ("watermark", "ts")
                )
        }) {
            return Err("unknown_field");
        }
        clock.idle = false;
        match op {
            "change" => self.change(v, out)?,
            "idle" => clock.idle = true,
            "end" => clock.ended = true,
            "watermark" => {
                let ts = v["ts"].as_i64().ok_or("invalid_time")?;
                if clock.high.is_some_and(|old| ts < old) {
                    return Err("watermark_regression");
                }
                clock.high = Some(ts);
            }
            _ => return Err("invalid_operation"),
        }
        let active = self.clocks.iter().filter(|p| !p.idle && !p.ended);
        let next = if self.clocks.iter().all(|c| c.ended) {
            Some(i64::MAX)
        } else {
            active.map(|p| p.high).min().flatten()
        };
        if let Some(ts) = next
            && self.watermark.is_none_or(|w| ts > w)
        {
            if self.plan.window != Window::Changes {
                self.close(ts, out)?
            }
            self.watermark = Some(ts);
        }
        Ok(())
    }

    fn change(&mut self, v: &Value, out: &mut Vec<Value>) -> Result<()> {
        let image = |name: &str| {
            if v[name].is_null() {
                Ok(None)
            } else {
                self.plan.read(&v[name]).map(Some)
            }
        };
        let before = image("before")?;
        let after = image("after")?;
        if before.is_none() && after.is_none() {
            return Err("missing_image");
        }
        let mut groups = BTreeSet::new();
        for (_, r) in before.iter().chain(after.iter()) {
            // An update spanning even one finalized window needs reconciliation
            // as a whole. Never apply just the surviving half of a correction.
            if self.plan.window != Window::Changes
                && self.watermark.is_some_and(|w| {
                    self.plan
                        .spans(r.ts)
                        .any(|(_, end)| end + self.plan.lateness <= w)
                })
            {
                out.push(json!({"op":"late","watermark":self.watermark,"change":v}));
                return Ok(());
            }
            groups.insert(&r.group);
        }
        let previous = if self.plan.window == Window::Changes {
            Some(self.totals())
        } else {
            None
        };
        if let Some((key, expected)) = &before
            && self.rows.remove(key).as_ref() != Some(expected)
        {
            return Err("before_mismatch");
        }
        if let Some((key, row)) = &after
            && self.rows.insert(key.clone(), row.clone()).is_some()
        {
            return Err("duplicate_key");
        }
        if let Some(old) = previous {
            let new = self.totals();
            for g in groups {
                if old.get(g) == new.get(g) {
                    continue;
                }
                let row = |m: &BTreeMap<String, i128>| {
                    m.get(g).map(|sum| self.output(g, *sum)).transpose()
                };
                out.push(json!({"before":row(&old)?,"after":row(&new)?}));
            }
        }
        Ok(())
    }

    fn totals(&self) -> BTreeMap<String, i128> {
        let mut result = BTreeMap::new();
        for row in self.rows.values() {
            *result.entry(row.group.clone()).or_default() += i128::from(row.amount)
        }
        result
    }

    fn output(&self, g: &str, sum: i128) -> Result<Value> {
        let key: Value = serde_json::from_str(g).map_err(|_| "invalid_group")?;
        let sum = i64::try_from(sum).map_err(|_| "numeric_overflow")?;
        Ok(json!({(self.plan.group.clone()):key,"sum":sum}))
    }

    fn close(&mut self, ts: i64, out: &mut Vec<Value>) -> Result<()> {
        let due = |end: i64| end + self.plan.lateness <= ts;
        let mut windows: BTreeMap<(i64, i64, String), i128> = BTreeMap::new();
        let mut remove = Vec::new();
        if self.plan.window == Window::Session {
            // Rebuild sessions from the live keyed images. Deleting a bridge
            // can split an open session, so a union-only index is insufficient.
            let mut rows: Vec<_> = self.rows.iter().collect();
            rows.sort_by_key(|(k, r)| (&r.group, r.ts, *k));
            let mut i = 0;
            while i < rows.len() {
                let row = rows[i].1;
                let mut end = row.ts + self.plan.size;
                let mut j = i;
                let mut sum = 0_i128;
                while j < rows.len() && rows[j].1.group == row.group && rows[j].1.ts < end {
                    sum += i128::from(rows[j].1.amount);
                    end = rows[j].1.ts + self.plan.size;
                    j += 1;
                }
                if due(end) {
                    windows.insert((end, row.ts, row.group.clone()), sum);
                    remove.extend(rows[i..j].iter().map(|(k, _)| (*k).clone()));
                }
                i = j;
            }
        } else {
            for (key, row) in &self.rows {
                let mut finished = true;
                for (start, end) in self.plan.spans(row.ts) {
                    if !due(end) {
                        finished = false;
                        continue;
                    }
                    if self
                        .watermark
                        .is_none_or(|old| old < end + self.plan.lateness)
                    {
                        *windows.entry((end, start, row.group.clone())).or_default() +=
                            i128::from(row.amount);
                        if windows.len() + out.len() > MAX_RESULTS {
                            return Err("capacity_exceeded");
                        }
                    }
                }
                if finished {
                    remove.push(key.clone())
                }
            }
        }
        for ((end, start, g), sum) in windows {
            let mut item = self.output(&g, sum)?;
            item["windowStart"] = json!(start);
            item["windowEnd"] = json!(end);
            out.push(item);
        }
        for key in remove {
            self.rows.remove(&key);
        }
        Ok(())
    }

    /// Store the digest alongside the immutable checkpoint manifest.
    pub fn snapshot(&self) -> (Vec<u8>, [u8; 32]) {
        let bytes = serde_json::to_vec(&("flowra.stream@1", self)).expect("serializable state");
        let digest = Sha256::digest(&bytes).into();
        (bytes, digest)
    }

    pub fn restore(plan: &Plan, bytes: &[u8], digest: [u8; 32]) -> Result<Self> {
        if bytes.len() > 16 * 1024 * 1024 || Sha256::digest(bytes)[..] != digest {
            return Err("snapshot_corrupt");
        }
        let (format, state): (String, Self) =
            serde_json::from_slice(bytes).map_err(|_| "invalid_snapshot")?;
        Self::new(plan.clone())?;
        if format != "flowra.stream@1"
            || &state.plan != plan
            || state.clocks.len() != plan.partitions
            || state.rows.len() > MAX_ROWS
            || state
                .rows
                .values()
                .any(|r| !(i64::MIN + 3 * DAY..=i64::MAX - 3 * DAY).contains(&r.ts))
        {
            return Err("incompatible_snapshot");
        }
        Ok(state)
    }
}

fn handle(req: Request) -> std::result::Result<Value, PluginError> {
    if req.operation != "transform" {
        return Err(PluginError::new("unsupported_operation"));
    }
    let plan: Plan = serde_json::from_value(req.config)
        .map_err(|_| PluginError::at("invalid_config", "/config"))?;
    let mut engine = Engine::new(plan).map_err(|code| PluginError::at(code, "/config"))?;
    let records = req.input["records"]
        .as_array()
        .ok_or_else(|| PluginError::at("invalid_input", "/input/records"))?;
    let mut output = engine
        .apply(records)
        .map_err(|(i, code)| PluginError::at(code, format!("/input/records/{i}")))?;
    let end: Vec<_> = engine
        .clocks
        .iter()
        .enumerate()
        .filter(|(_, c)| !c.ended)
        .map(|(i, _)| json!({"op":"end","partition":i}))
        .collect();
    output.extend(
        engine
            .apply(&end)
            .map_err(|(_, code)| PluginError::at(code, "/input/records"))?,
    );
    if output.len() > MAX_RESULTS {
        return Err(PluginError::new("capacity_exceeded"));
    }
    Ok(json!({"records":output}))
}

flowra_plugin_sdk::export_plugin!(handle);

#[cfg(test)]
mod tests;
