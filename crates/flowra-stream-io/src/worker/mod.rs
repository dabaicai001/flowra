//! A signed native source allocation. All state transitions, including output
//! visibility and layout changes, linearize at the shared stream row CAS.
use super::*;
use flowra::plan::{CompiledPlan, EngineError, compile_builtin, state::UnitScope};
use serde::Serialize;
use std::time::{Duration, Instant};
use tokio::runtime::Runtime;
mod engine;
mod lookup;
mod store;
#[cfg(test)]
mod tests;

/// Client-side bound for shared-store operations. The database connection
/// sets statement_timeout=15s for server-side stalls; this also covers a
/// silently dropped TCP connection where no server error can arrive.
const STORE_TIMEOUT: Duration = Duration::from_secs(20);

async fn bounded_store<T>(
    future: impl std::future::Future<Output = Result<T>>,
    timeout: Duration,
    timeout_code: &'static str,
) -> Result<T> {
    tokio::time::timeout(timeout, future)
        .await
        .map_err(|_| timeout_code)?
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Policy {
    binding: String,
    mode: String,
    source_generation: Option<i64>,
    offset: i64,
    #[serde(default)]
    dimensions: std::collections::BTreeMap<String, lookup::Dimension>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Command {
    profile: String,
    sql: String,
    #[serde(default)]
    sql_key: String,
    action: String,
    session_mode: Option<String>,
    generation: i64,
    units: u8,
    unit: u8,
    run_ms: u64,
    poll_ms: u64,
    page_rows: usize,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Run {
    version: u8,
    plan: String,
    epoch: i64,
    units: u8,
    next: i64,
    sent: i64,
    paused: bool,
    target: Option<u8>,
    states: Vec<Value>,
    page: Vec<Value>,
    parts: Vec<Option<Value>>,
    previous: Option<Vec<Value>>,
}

impl Run {
    fn new(plan: String, units: u8, next: i64) -> Result<Self> {
        Ok(Self {
            version: 1,
            plan,
            units,
            next,
            epoch: 1,
            sent: 0,
            paused: false,
            target: None,
            states: engine::empty(units)?,
            page: vec![],
            parts: vec![None; units as usize],
            previous: None,
        })
    }
    fn transition(&mut self, plan: &CompiledPlan, target: u8) -> Result<()> {
        // A drain is also an epoch change: old allocations may not restart
        // processing when the operator later resumes the same shard layout.
        if target == 0 {
            self.paused = true;
        } else {
            if self.units != target {
                let scaled = engine::migrate(plan, &self.states, target)?;
                self.previous = Some(std::mem::replace(&mut self.states, scaled));
                self.units = target;
            }
            self.paused = false;
        }
        self.epoch = self.epoch.checked_add(1).ok_or("generation_overflow")?;
        self.target = None;
        self.parts = vec![None; self.units as usize];
        Ok(())
    }
    fn control(&mut self, plan: &CompiledPlan, cmd: &Command) -> Result<()> {
        match cmd.action.as_str() {
            "rollback" if self.page.is_empty() && self.target.is_none() => {
                self.states = self.previous.take().ok_or("rollback_unavailable")?;
                self.units = self.states.len() as u8;
                self.transition(plan, self.units)
            }
            "resume" if self.paused && cmd.units == self.units => self.transition(plan, self.units),
            "rescale" | "drain" if !self.paused && self.target.is_none() => {
                let target = if cmd.action == "drain" { 0 } else { cmd.units };
                if target == self.units {
                    return Err("unchanged_layout");
                }
                if self.page.is_empty() {
                    self.transition(plan, target)
                } else {
                    self.target = Some(target);
                    Ok(())
                }
            }
            "abort" if !self.page.is_empty() => {
                // Retain the frozen input and the last committed checkpoint.
                // A replacement generation repeats the whole uncommitted page.
                self.parts.fill(None);
                self.target = None;
                self.paused = true;
                self.epoch = self.epoch.checked_add(1).ok_or("generation_overflow")?;
                Ok(())
            }
            _ => Err("invalid_transition"),
        }
    }
    fn accept(&mut self, plan: &CompiledPlan, unit: u8, part: Value) -> Result<Vec<Value>> {
        self.parts[unit as usize] = Some(part);
        if self.parts.iter().any(Option::is_none) {
            return Ok(vec![]);
        }
        let mut events = Vec::new();
        for (state, prepared) in self.states.iter_mut().zip(self.parts.iter_mut()) {
            let mut part = prepared.take().ok_or("missing_part")?;
            *state = part["state"].take();
            events.append(part["events"].as_array_mut().ok_or("invalid_part")?);
        }
        events.sort_by_key(|e| e["sourceSeq"].as_i64());
        self.next = self
            .next
            .checked_add(self.page.len() as i64)
            .ok_or("offset_overflow")?;
        self.sent = self
            .sent
            .checked_add(events.len() as i64)
            .ok_or("offset_overflow")?;
        self.page.clear();
        self.previous = None;
        if let Some(target) = self.target {
            self.transition(plan, target)?
        }
        Ok(events)
    }

    fn report(&self, stream: &str, reader: &Option<lookup::Reader>) -> Value {
        json!({"snapshot":{"stream":stream,"generation":self.epoch,"units":self.units,"next":self.next,
            "outputRows":self.sent,"paused":self.paused,"pendingUnits":self.target,
            "pendingRows":self.page.len(),"prepared":self.parts.iter().map(Option::is_some).collect::<Vec<_>>(),
            "plan":self.plan,"lookup":reader.as_ref().map(|r|&r.metrics)}})
    }
}

struct Resident {
    key: (String, i64, u8),
    db: Client,
    reader: Option<lookup::Reader>,
    session: Option<Session>,
}

pub struct StreamWorker {
    runtime: Runtime,
    resident: Option<Resident>,
}
impl NativePlugin for StreamWorker {
    fn create() -> std::result::Result<Self, PluginError> {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .map(|runtime| Self {
                runtime,
                resident: None,
            })
            .map_err(|_| PluginError::new("runtime_unavailable"))
    }
    fn handle(&mut self, req: NativeRequest) -> std::result::Result<Value, PluginError> {
        let continuous = req.config["session_mode"] == "continuous-v1";
        let mut result = self.execute(req).map_err(PluginError::new)?;
        if continuous {
            result["renewSession"] = json!(self.resident.is_some());
        }
        Ok(result)
    }
}

impl StreamWorker {
    fn execute(&mut self, req: NativeRequest) -> Result<Value> {
        if req.operation != "snapshot" || req.input.get("rangePlan").is_some() {
            return Err("unsupported_operation");
        }
        let cmd: Command =
            serde_json::from_value(req.config).map_err(|_| "invalid_stream_config")?;
        if !profile::identifier(&cmd.profile)
            || !(1..=flowra::plan::key::MAX_SHARD_UNITS).contains(&cmd.units)
            || cmd.unit >= cmd.units
            || !(50..=60000).contains(&cmd.poll_ms)
            || cmd.generation < 1
            || cmd.run_ms > 86300000
            || !(1..=100).contains(&cmd.page_rows)
        {
            return Err("invalid_stream_config");
        }
        engine::layout(cmd.units).check().map_err(|e| e.code)?;
        let continuous = match cmd.session_mode.as_deref() {
            None | Some("once") => false,
            Some("continuous-v1")
                if matches!(cmd.action.as_str(), "run" | "standby") && cmd.run_ms >= 1000 =>
            {
                if std::env::var("FLOWRA_NATIVE_RENEWAL").as_deref() != Ok("1") {
                    return Err("renewal_host_required");
                }
                true
            }
            _ => return Err("invalid_session_mode"),
        };
        let (p, vault) = profile::profile(&cmd.profile)?;
        let stream = &p.stream;
        if req.input["snapshotId"] != *stream {
            return Err("stream_identity_mismatch");
        }
        let mut policy = p.worker.ok_or("worker_not_authorized")?;
        if !profile::identifier(&policy.binding)
            || policy.offset < 0
            || !matches!(
                (&p.endpoint, policy.mode.as_str(), policy.source_generation),
                (
                    profile::Endpoint::Postgres { .. },
                    "cdc" | "envelope",
                    Some(1..)
                ) | (profile::Endpoint::Kafka { .. }, "kafka", None)
            )
        {
            return Err("invalid_stream_policy");
        }
        let mut spec = json!({"taskId":stream,"sql":cmd.sql});
        if !cmd.sql_key.is_empty() {
            spec["sqlKey"] = json!(cmd.sql_key)
        }
        let plan = compile_builtin(&spec).map_err(|e| e.code)?;
        let pin = format!(
            "{:x}",
            Sha256::digest(
                serde_json::to_vec(&json!([
                    "flowra.stream.worker@1",
                    stream,
                    plan.digest,
                    cmd.profile,
                    p.endpoint,
                    policy
                ]))
                .map_err(|_| "invalid_stream_plan")?
            )
        );
        let rt = &self.runtime;
        let key = (pin.clone(), cmd.generation, cmd.unit);
        let renewed = self.resident.is_some();
        let (mut db, mut reader, mut session) = match self.resident.take() {
            Some(previous) if continuous && previous.key == key => {
                (previous.db, previous.reader, previous.session)
            }
            Some(_) => return Err("stream_plan_mismatch"),
            None => (rt.block_on(p.batches.connect(&vault))?, None, None),
        };
        let active = matches!(cmd.action.as_str(), "run" | "standby");
        if cmd.action == "standby" && (cmd.generation == 1 || cmd.run_ms == 0) {
            return Err("invalid_standby");
        }
        if active && !renewed {
            if cmd.generation == 1 {
                rt.block_on(bounded_store(
                    store::initialize(
                        &db,
                        stream,
                        &Run::new(pin.clone(), cmd.units, policy.offset)?,
                    ),
                    STORE_TIMEOUT,
                    "stream_store_unavailable",
                ))?;
            }
            rt.block_on(bounded_store(
                store::claim(&db, stream, cmd.generation, cmd.unit),
                STORE_TIMEOUT,
                "stream_store_unavailable",
            ))?;
        }
        let mut seen = -1;
        let deadline = Instant::now() + Duration::from_millis(cmd.run_ms);
        let sleep = || {
            std::thread::sleep(
                Duration::from_millis(cmd.poll_ms)
                    .min(deadline.saturating_duration_since(Instant::now())),
            )
        };
        let mut last = None;
        let mut cached: Option<(i64, Value)> = None;
        let mut waiting = cmd.action == "standby" && !renewed;
        loop {
            if Instant::now() >= deadline {
                if waiting {
                    return Err("standby_timeout");
                }
                if let Some(report) = last.take() {
                    if continuous {
                        self.resident = Some(Resident {
                            key,
                            db,
                            session,
                            reader,
                        });
                    }
                    return Ok(report);
                }
            }
            let Some((revision, mut state)) = rt.block_on(bounded_store(
                store::load(&db, stream, seen),
                STORE_TIMEOUT,
                "stream_store_unavailable",
            ))?
            else {
                sleep();
                continue;
            };
            if state.plan != pin {
                return Err("stream_plan_mismatch");
            }
            if cmd.action == "status" {
                return Ok(state.report(stream, &reader));
            }
            if waiting && state.epoch == cmd.generation - 1 {
                seen = revision;
                sleep();
                continue;
            }
            waiting = false;
            if state.epoch != cmd.generation {
                if renewed || last.is_some() {
                    return Ok(state.report(stream, &reader));
                }
                return Err("stale_generation");
            }
            if !active {
                state.control(&plan, &cmd)?;
                if rt.block_on(bounded_store(
                    store::save(&mut db, stream, revision, &state, vec![]),
                    STORE_TIMEOUT,
                    "stream_commit_unknown",
                ))? {
                    return Ok(state.report(stream, &reader));
                }
                return Err("stream_conflict");
            }
            if state.units != cmd.units {
                return Err("stream_layout_mismatch");
            }
            if state.paused {
                return Ok(state.report(stream, &reader));
            }
            if state.page.is_empty() {
                if cmd.unit != 0 {
                    seen = revision;
                    last = Some(state.report(stream, &reader));
                    sleep();
                    continue;
                }
                if session.is_none() {
                    session = Some(rt.block_on(p.endpoint.connect(&vault))?)
                }
                let source = session.as_ref().ok_or("session_unavailable")?;
                state.page = rt
                    .block_on(async {
                        tokio::time::timeout(
                            Duration::from_secs(30),
                            source.page_for(state.next, cmd.page_rows, policy.source_generation),
                        )
                        .await
                    })
                    .map_err(|_| "source_timeout")??;
                if state.page.is_empty() {
                    last = Some(state.report(stream, &reader));
                    sleep();
                    continue;
                }
                if state.units > 1 {
                    // Freeze one common input page before any shard can publish.
                    rt.block_on(bounded_store(
                        store::save(&mut db, stream, revision, &state, vec![]),
                        STORE_TIMEOUT,
                        "stream_commit_unknown",
                    ))?;
                    continue;
                }
            }
            if state.parts[cmd.unit as usize].is_some() {
                seen = revision;
                last = Some(state.report(stream, &reader));
                sleep();
                continue;
            }
            let scope =
                UnitScope::new(engine::layout(state.units), cmd.unit).map_err(|e| e.code)?;
            let snapshot = &state.states[cmd.unit as usize];
            let part = if let Some((_, part)) = cached.take().filter(|(pos, _)| *pos == state.next)
            {
                part
            } else {
                let mut resolver = |alias: &str, key: &Value| {
                    let mut fetch = || -> Result<Option<Value>> {
                        if reader.is_none() {
                            let policy = policy
                                .dimensions
                                .remove(alias)
                                .ok_or("lookup_not_authorized")?;
                            let node = plan
                                .nodes
                                .iter()
                                .find(|n| n.config["lookupProfile"] == alias)
                                .ok_or("invalid_lookup")?;
                            reader = Some(rt.block_on(policy.connect(
                                alias.to_owned(),
                                &vault,
                                &node.config["rightKey"],
                            ))?);
                        }
                        rt.block_on(
                            reader
                                .as_mut()
                                .ok_or("lookup_unavailable")?
                                .fetch(alias, key),
                        )
                    };
                    fetch().map_err(|e| EngineError::new(e, "dimension query failed"))
                };
                engine::process(
                    &plan,
                    scope,
                    snapshot,
                    &state.page,
                    &policy.mode,
                    &mut resolver,
                )?
            };
            let start = state.next;
            if state.units > 1 {
                cached = Some((start, part.clone()))
            }
            let events = state.accept(&plan, cmd.unit, part)?;
            if rt.block_on(bounded_store(
                store::save(&mut db, stream, revision, &state, events),
                STORE_TIMEOUT,
                "stream_commit_unknown",
            ))? {
                last = Some(state.report(stream, &reader));
                if state.epoch != cmd.generation {
                    return last.ok_or("stream_conflict");
                }
                if state.next == start {
                    seen = revision + 1;
                }
            }
        }
    }
}
