use crate::Role;
use crate::console::{Command, PluginRef, PluginSubmit, Submit};
use crate::control::Control;
use crate::dispatch::{AlgorithmRef, DEFAULT_POOL, Placement, Priority, UnitResources};
use crate::plugin::{Package, PluginError, PluginRecord, RunPayload, load_payload};
use crate::queue::PendingJobs;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Instant;

/// Shared command execution for the development console, the management API
/// and local lifecycle actions. The console and management server call this
/// concurrently; all mutable state lives behind the existing synchronized
/// handles (dispatch, plugin catalog, control leases and the legacy queue).
pub(crate) struct Runtime {
    pub role: Role,
    pub node_id: String,
    pub control: Option<Arc<Control>>,
    pub jobs: Arc<Mutex<Option<PendingJobs>>>,
    pub shutdown: mpsc::SyncSender<Command>,
    pub config_summary: Value,
    /// Optional wake handle for the dedicated management sync controller.
    /// API handlers only coalesce a non-blocking wake; they never run the
    /// controller loop or submit managed sync jobs themselves.
    /// `Mutex::new(None)` still infers this type at every construction site.
    pub sync_wake: Mutex<Option<Arc<SyncWake>>>,
}

impl Runtime {
    pub fn execute(&self, command: Command) -> Result<Value, String> {
        let command = match command {
            Command::PluginSubmit(request) => match self.prepare_plugin_submit(request) {
                Ok(submit) => Command::Submit(submit),
                Err(event) => return Ok(event),
            },
            other => other,
        };
        if let Some(response) = self.plugin_catalog_command(&command) {
            return Ok(response);
        }
        if command == Command::Reload {
            return Ok(if self.request_reload() {
                json!({"event":"worker","action":"reload","ok":true})
            } else {
                json!({"event":"rejected","reason":"coordinator_only"})
            });
        }
        let has_workers = || {
            self.control
                .as_ref()
                .is_some_and(|control| control.has_workers())
        };
        let dispatcher = self
            .control
            .as_ref()
            .and_then(|control| control.dispatch.as_ref());
        if let Some(dispatch) = dispatcher {
            // Dispatch does not use the legacy queue mutex. Never hold that
            // mutex while a scheduler command may wait on the shared
            // metadata store or a Worker acknowledgement.
            let response = match command {
                Command::Stop(reason) => json!({"event":"stopped", "reason":reason}),
                Command::ReadError => return Err("console read failed".into()),
                Command::Invalid(reason) => json!({"event":"rejected", "reason":reason}),
                Command::Health => {
                    let mut response = dispatch.command(&Command::Health).map_err(str::to_owned)?;
                    if let Some(connection) = &self.control {
                        connection.health(self.role, &mut response);
                    }
                    if let Some(leadership) = self.config_summary.get("leadership") {
                        response["leadership"] = leadership.clone();
                    }
                    return Ok(response);
                }
                other => dispatch.command(&other).map_err(str::to_owned)?,
            };
            return Ok(response);
        }
        let mut jobs = self
            .jobs
            .lock()
            .map_err(|_| "job queue failed".to_owned())?;
        let mut response = match (command, &mut *jobs) {
            (Command::Stop(reason), _) => {
                json!({"event":"stopped", "reason":reason})
            }
            (Command::ReadError, _) => return Err("console read failed".into()),
            (Command::Invalid(reason), _) => json!({"event":"rejected", "reason":reason}),
            (Command::Health, Some(queue)) => json!({"event":"health", "pending":queue.len()}),
            (Command::Health, None) => json!({"event":"health", "registered":false}),
            (Command::Submit(request), None) => {
                json!({"event":"rejected", "reason":"coordinator_only", "job_id":request.id})
            }
            (Command::Status(id) | Command::Cancel(id), None) => {
                json!({"event":"rejected", "reason":"coordinator_only", "job_id":id})
            }
            (Command::PluginSubmit(_), _) => {
                json!({"event":"rejected", "reason":"invalid_command"})
            }
            (Command::Submit(request), Some(queue)) => {
                if is_legacy_submit(&request) {
                    queue.submit(&request.id, has_workers())
                } else {
                    json!({"event":"rejected","reason":"dispatch_unavailable","job_id":request.id})
                }
            }
            (Command::Cancel(_), Some(_)) => {
                json!({"event":"rejected","reason":"dispatch_unavailable"})
            }
            (Command::Status(id), Some(queue)) => queue.status(&id, has_workers()),
            _ => json!({"event":"rejected","reason":"invalid_command"}),
        };
        drop(jobs);
        if response["event"] == "health" {
            if let Some(connection) = &self.control {
                connection.health(self.role, &mut response);
            }
            if let Some(leadership) = self.config_summary.get("leadership") {
                response["leadership"] = leadership.clone();
            }
        }
        Ok(response)
    }

    pub fn health_snapshot(&self) -> Value {
        self.execute(Command::Health)
            .unwrap_or_else(|reason| json!({"event":"error","reason":reason}))
    }

    pub fn request_reload(&self) -> bool {
        self.control
            .as_ref()
            .is_some_and(|connection| connection.request_reload())
    }

    pub fn request_shutdown(&self) -> bool {
        self.shutdown.try_send(Command::Stop("management")).is_ok()
    }

    pub(crate) fn install_sync_wake(&self, wake: Arc<SyncWake>) -> bool {
        self.sync_wake
            .lock()
            .map(|mut slot| {
                *slot = Some(wake);
                true
            })
            .unwrap_or(false)
    }

    pub(crate) fn clear_sync_wake(&self) {
        if let Ok(mut slot) = self.sync_wake.lock() {
            *slot = None;
        }
    }

    /// Coalesce a controller wakeup without blocking on the controller or any
    /// store lock. A bounded channel of capacity one only ever holds a single
    /// pending wakeup, so bursts of API mutations cannot grow memory.
    pub(crate) fn wake_sync_controller(&self) {
        if let Ok(slot) = self.sync_wake.lock()
            && let Some(wake) = slot.as_ref()
        {
            wake.wake_all();
        }
    }

    /// Coalesce targeted wakes for persisted sync record ids named by a
    /// management mutation. The ids are only hints; the controller reloads each
    /// record before acting. Never blocks on the controller or a store lock.
    pub(crate) fn wake_sync_ids(&self, ids: &[String]) {
        if let Ok(slot) = self.sync_wake.lock()
            && let Some(wake) = slot.as_ref()
        {
            wake.wake_records(ids);
        }
    }

    /// Coalesce scheduler terminal-state hints. Called by the dispatch hook
    /// after a managed job terminal state has been committed; the hook must not
    /// block on the controller, so this only touches the bounded wake set and
    /// the capacity-one channel.
    pub(crate) fn wake_sync_jobs(&self, ids: &[String]) {
        if let Ok(slot) = self.sync_wake.lock()
            && let Some(wake) = slot.as_ref()
        {
            wake.wake_jobs(ids);
        }
    }

    pub fn has_dispatch(&self) -> bool {
        self.control
            .as_ref()
            .is_some_and(|control| control.dispatch.is_some())
    }

    /// Seed the in-memory drain set from durable maintenance records.
    pub(crate) fn load_node_draining(&self, ids: impl IntoIterator<Item = String>) {
        if let Some(control) = self.control.as_ref() {
            control.load_draining(ids);
        }
    }

    /// Update one node's maintenance drain flag. Callers persist the durable
    /// record and audit event first, then call `refresh_dispatch` so pending
    /// jobs are re-planned before the next Worker poll.
    pub(crate) fn set_node_draining(&self, id: &str, draining: bool) -> bool {
        self.control
            .as_ref()
            .is_some_and(|control| control.set_draining(id, draining))
    }

    pub(crate) fn refresh_dispatch(&self) -> Result<(), &'static str> {
        if let Some(dispatch) = self.control.as_ref().and_then(|c| c.dispatch.as_ref()) {
            dispatch.refresh()?;
        }
        Ok(())
    }

    /// Paginated current/history jobs assigned to one Worker. The scheduler
    /// owns the authoritative active overlay and the bounded history scan.
    pub fn node_jobs(
        &self,
        worker: &str,
        scope: &str,
        cursor: usize,
        limit: usize,
    ) -> Result<Value, &'static str> {
        let dispatch = self
            .control
            .as_ref()
            .and_then(|control| control.dispatch.as_ref())
            .ok_or("dispatch_unavailable")?;
        dispatch.node_jobs(worker, scope, cursor, limit)
    }

    pub fn node_jobs_page(
        &self,
        worker: &str,
        scope: &str,
        page: usize,
        limit: usize,
    ) -> Result<Value, &'static str> {
        let dispatch = self
            .control
            .as_ref()
            .and_then(|control| control.dispatch.as_ref())
            .ok_or("dispatch_unavailable")?;
        dispatch.node_jobs_page(worker, scope, page, limit)
    }

    pub fn has_plugins(&self) -> bool {
        self.control
            .as_ref()
            .is_some_and(|control| control.plugins.is_some())
    }

    /// Run a static catalog/staging operation against the Coordinator plugin
    /// store under its lock. Used by T11 offline import, uninstall and version
    /// switching. None of these operations execute plugin code or contact a
    /// Worker; `PluginStore` itself enforces the shared/local backend split.
    pub fn with_plugin_store<T>(
        &self,
        f: impl FnOnce(&mut crate::plugin::PluginStore) -> Result<T, PluginError>,
    ) -> Result<T, PluginError> {
        let plugins = self
            .control
            .as_ref()
            .and_then(|control| control.plugins.clone())
            .ok_or_else(|| PluginError::new("plugins_unavailable"))?;
        let mut store = plugins
            .lock()
            .map_err(|_| PluginError::new("catalog_busy"))?;
        f(&mut store)
    }

    pub fn list_jobs(&self, limit: usize, offset: usize) -> Result<Vec<Value>, &'static str> {
        if let Some(dispatch) = self.control.as_ref().and_then(|c| c.dispatch.as_ref()) {
            return dispatch.list_jobs(limit, offset);
        }
        let jobs = self.jobs.lock().map_err(|_| "job queue failed")?;
        let Some(queue) = &*jobs else {
            return Ok(vec![]);
        };
        let has_workers = self
            .control
            .as_ref()
            .is_some_and(|control| control.has_workers());
        Ok(queue
            .ids()
            .into_iter()
            .map(|id| {
                let mut event = queue.status(&id, has_workers);
                event["run_id"] = Value::Null;
                event
            })
            .collect())
    }

    pub fn find_run(&self, run_id: &str) -> Result<Option<Value>, &'static str> {
        if let Some(dispatch) = self.control.as_ref().and_then(|c| c.dispatch.as_ref()) {
            return dispatch.find_run(run_id);
        }
        Ok(None)
    }

    pub fn cancel_run(&self, run_id: &str) -> Result<Value, &'static str> {
        let Some(dispatch) = self.control.as_ref().and_then(|c| c.dispatch.as_ref()) else {
            return Err("dispatch_unavailable");
        };
        let Some(job) = dispatch.find_run(run_id)? else {
            return Err("run_not_found");
        };
        let Some(job_id) = job["job_id"].as_str() else {
            return Err("invalid_job_record");
        };
        dispatch.command(&Command::Cancel(job_id.to_owned()))
    }

    pub fn scheduling_queue(&self, offset: usize) -> Result<Value, &'static str> {
        self.control
            .as_ref()
            .and_then(|c| c.dispatch.as_ref())
            .ok_or("dispatch_unavailable")?
            .queue(offset)
    }

    pub fn validate_submit(&self, request: &Submit) -> Result<Value, &'static str> {
        if let Some(dispatch) = self.control.as_ref().and_then(|c| c.dispatch.as_ref()) {
            return dispatch.validate_submit(request);
        }
        if !is_legacy_submit(request) {
            return Err("dispatch_unavailable");
        }
        let jobs = self.jobs.lock().map_err(|_| "job queue failed")?;
        let has_workers = self
            .control
            .as_ref()
            .is_some_and(|control| control.has_workers());
        if jobs.as_ref().is_some_and(|queue| queue.has(&request.id)) {
            return Ok(json!({
                "valid": true,
                "existing": true,
                "state": "Pending",
                "wouldStart": false,
            }));
        }
        Ok(json!({
            "valid": true,
            "existing": false,
            "wouldStart": false,
            "waitReason": if has_workers { "dispatch_unavailable" } else { "no_available_worker" },
            "blocked": null,
            "assignments": [],
        }))
    }

    pub fn prepare_run(
        &self,
        id: &str,
        version: &str,
        payload: &RunPayload,
    ) -> Result<crate::plugin::PluginRun, PluginError> {
        let plugins = self
            .control
            .as_ref()
            .and_then(|control| control.plugins.clone())
            .ok_or_else(|| PluginError::new("plugins_unavailable"))?;
        let store = plugins
            .lock()
            .map_err(|_| PluginError::new("catalog_busy"))?;
        store.prepare(id, version, payload)
    }

    pub fn plugin_list(&self) -> Result<(u64, Vec<PluginRecord>), PluginError> {
        let Some(plugins) = self
            .control
            .as_ref()
            .and_then(|control| control.plugins.clone())
        else {
            return Ok((0, vec![]));
        };
        let store = plugins
            .lock()
            .map_err(|_| PluginError::new("catalog_busy"))?;
        let records = store.list()?;
        let revision = store.current_revision()?;
        Ok((revision, records))
    }

    pub fn plugin_record(
        &self,
        id: &str,
        version: &str,
    ) -> Result<(u64, Option<PluginRecord>), PluginError> {
        let Some(plugins) = self
            .control
            .as_ref()
            .and_then(|control| control.plugins.clone())
        else {
            return Ok((0, None));
        };
        let store = plugins
            .lock()
            .map_err(|_| PluginError::new("catalog_busy"))?;
        let record = store.get(id, version)?;
        let revision = store.current_revision()?;
        Ok((revision, record))
    }

    pub fn install_plugin(&self, path: &Path) -> Result<(PluginRecord, bool, u64), PluginError> {
        let plugins = self
            .control
            .as_ref()
            .and_then(|control| control.plugins.clone())
            .ok_or_else(|| PluginError::new("plugins_unavailable"))?;
        let package = Package::load(path)?;
        let mut store = plugins
            .lock()
            .map_err(|_| PluginError::new("catalog_busy"))?;
        let (record, created) = store.install(package)?;
        let revision = store.current_revision()?;
        Ok((record, created, revision))
    }

    pub fn set_plugin_enabled(
        &self,
        id: &str,
        version: &str,
        enabled: bool,
    ) -> Result<(PluginRecord, u64), PluginError> {
        let plugins = self
            .control
            .as_ref()
            .and_then(|control| control.plugins.clone())
            .ok_or_else(|| PluginError::new("plugins_unavailable"))?;
        let mut store = plugins
            .lock()
            .map_err(|_| PluginError::new("catalog_busy"))?;
        let record = store.set_enabled(id, version, enabled)?;
        let revision = store.current_revision()?;
        Ok((record, revision))
    }

    fn prepare_plugin_submit(&self, request: PluginSubmit) -> Result<Submit, Value> {
        let payload =
            load_payload(&request.payload).map_err(|error| job_rejection(&request.id, error))?;
        let run = self
            .prepare_run(&request.plugin.id, &request.plugin.version, &payload)
            .map_err(|error| job_rejection(&request.id, error))?;
        Ok(Submit {
            id: request.id,
            units: request.units,
            capability: crate::dispatch::PLUGIN.to_owned(),
            pool: request.pool,
            placement: request.placement,
            per_unit: request.per_unit,
            priority: request.priority,
            algorithm: request.algorithm,
            timeout_ms: request.timeout_ms,
            plugin: Some(run),
            sync_id: None,
        })
    }

    fn plugin_catalog_command(&self, command: &Command) -> Option<Value> {
        match command {
            Command::PluginList => Some(self.plugin_list_event()),
            Command::PluginShow(spec) => Some(self.plugin_show_event(spec)),
            Command::PluginInstall(path) => Some(if self.role == Role::Coordinator {
                self.plugin_install_event(path)
            } else {
                plugin_role_rejection()
            }),
            Command::PluginEnable(spec) => Some(if self.role == Role::Coordinator {
                self.plugin_set_enabled_event(spec, true)
            } else {
                plugin_role_rejection()
            }),
            Command::PluginDisable(spec) => Some(if self.role == Role::Coordinator {
                self.plugin_set_enabled_event(spec, false)
            } else {
                plugin_role_rejection()
            }),
            _ => None,
        }
    }

    fn plugin_list_event(&self) -> Value {
        match self.plugin_list() {
            Ok((revision, records)) => json!({
                "event":"plugin",
                "action":"list",
                "ok":true,
                "revision":revision,
                "plugins":records.iter().map(plugin_summary).collect::<Vec<_>>(),
            }),
            Err(error) => plugin_failure("list", error),
        }
    }

    fn plugin_show_event(&self, spec: &PluginRef) -> Value {
        match self.plugin_record(&spec.id, &spec.version) {
            Ok((revision, Some(record))) => json!({
                "event":"plugin",
                "action":"show",
                "ok":true,
                "revision":revision,
                "plugin":plugin_summary(&record),
                "placement":record.placement(),
                "form":record.form,
            }),
            Ok((_, None)) => plugin_failure("show", PluginError::new("plugin_not_found")),
            Err(error) => plugin_failure("show", error),
        }
    }

    fn plugin_install_event(&self, path: &Path) -> Value {
        match self.install_plugin(path) {
            Ok((record, created, revision)) => json!({
                "event":"plugin",
                "action":"install",
                "ok":true,
                "created":created,
                "revision":revision,
                "plugin":plugin_summary(&record),
                "form":record.form,
            }),
            Err(error) => plugin_failure("install", error),
        }
    }

    fn plugin_set_enabled_event(&self, spec: &PluginRef, enabled: bool) -> Value {
        let action = if enabled { "enable" } else { "disable" };
        match self.set_plugin_enabled(&spec.id, &spec.version, enabled) {
            Ok((record, revision)) => json!({
                "event":"plugin",
                "action":action,
                "ok":true,
                "revision":revision,
                "plugin":plugin_summary(&record),
            }),
            Err(error) => plugin_failure(action, error),
        }
    }
}

pub(crate) fn is_legacy_submit(request: &Submit) -> bool {
    request.units == 1
        && request.capability == "probe"
        && request.plugin.is_none()
        && request.pool == DEFAULT_POOL
        && request.placement == Placement::default()
        && request.per_unit == UnitResources::default()
        && request.priority == Priority::Normal
        && request.algorithm == AlgorithmRef::default()
}

fn job_rejection(id: &str, error: PluginError) -> Value {
    json!({
        "event": "rejected",
        "job_id": id,
        "reason": error.code,
        "error": error,
    })
}

fn plugin_role_rejection() -> Value {
    json!({"event":"rejected","reason":"coordinator_only"})
}

pub(crate) fn plugin_failure(action: &str, error: PluginError) -> Value {
    json!({"event":"plugin","action":action,"ok":false,"error":error})
}

pub(crate) fn plugin_summary(record: &PluginRecord) -> Value {
    let mut summary = json!({
        "id": record.manifest.id,
        "name": record.manifest.name,
        "version": record.manifest.version,
        "type": record.kind().as_str(),
        "category": record.manifest.category,
        "description": record.manifest.description,
        "digest": record.artifact.digest,
        "sdkVersion": record.manifest.sdk_version,
        "permissions": record.manifest.permissions,
        "placement": record.placement(),
        "enabled": record.enabled,
        "uninstalled": record.uninstalled,
        "uninstalledAtMs": record.uninstalled_at_ms,
        "installedAtMs": record.installed_at_ms,
        "io": plugin_io(record),
    });
    if let Some(level) = record.manifest.output_level {
        summary["outputLevel"] = json!(level);
    }
    crate::plugin::responsibility::decorate_summary(&mut summary, record);
    summary
}

/// T07 node-library metadata: describe what a plugin consumes and produces,
/// whether a bounded Worker preview can execute it, and whether it can be a
/// logical plan node today. Derived from the static manifest/form only; no
/// plugin code is executed and no instance is loaded.
fn plugin_io(record: &PluginRecord) -> Value {
    let (
        inputs,
        outputs,
        input_description,
        output_description,
        previewable,
        plan_node,
        compatibility,
    ) = match record.manifest.kind {
        crate::plugin::PluginKind::Source => (
            Vec::<&str>::new(),
            vec!["records"],
            "无（数据源作为流程起点，不接收上游连线）",
            "记录流（discover 返回字段模式；read 返回一页记录，受 Worker 预览结果上限约束）",
            true,
            true,
            "可作为起点，连接到处理插件或写入目标；上游输入、悬空检查与前端连线会按方向校验。",
        ),
        crate::plugin::PluginKind::Transform => (
            vec!["records"],
            vec!["records"],
            "1 路记录流（records；仅接受 append 变更，缺少或多于 1 路输入会被诊断阻断）",
            "记录流（records；append）",
            true,
            true,
            "接收 1 路上游输入（数据源或处理插件），可连接到处理插件或写入目标；上游字段由处理插件表单按需选择。",
        ),
        crate::plugin::PluginKind::Sink => (
            vec!["records"],
            Vec::<&str>::new(),
            "1 路记录流（records）",
            "无（写入目标不产生输出流）",
            false,
            false,
            "仅作为流程终点；预览不会实例化写入目标（目标端零写入）；逻辑计划发布暂不支持写入目标节点（T24/T29 范围）。",
        ),
    };
    let fields: Vec<Value> = record
        .form
        .fields
        .iter()
        .map(|field| {
            let mut value = json!({
                "key": field.key,
                "label": field.label,
                "component": field.component,
                "required": field.required,
            });
            if let Some(default) = &field.default {
                value["default"] = default.clone();
            }
            value
        })
        .collect();
    json!({
        "inputs": inputs,
        "outputs": outputs,
        "inputDescription": input_description,
        "outputDescription": output_description,
        "previewable": previewable,
        "planNode": plan_node,
        "requiresUpstream": inputs == ["records"],
        "acceptsChanges": if inputs.is_empty() { Vec::<&str>::new() } else { vec!["append"] },
        "producesChanges": if outputs.is_empty() { Vec::<&str>::new() } else { vec!["append"] },
        "compatibility": compatibility,
        "fields": fields,
    })
}

/// Maximum number of distinct sync record ids coalesced between controller
/// rounds. The dirty set is deduplicated and bounded: overflowing it is not a
/// lost wakeup, it escalates the next controller round to a full persisted
/// scan. The capacity-one signal channel only ever carries one pending hint.
pub(crate) const SYNC_WAKE_QUEUE_CAPACITY: usize = 1024;

/// One coalesced wake hint for a persisted sync record.
#[derive(Clone, Debug)]
pub(crate) struct WakeEntry {
    pub(crate) id: String,
    /// True when the hint came from a scheduler terminal-state hook. Only these
    /// entries feed the terminal-commit to controller-processing latency ring.
    pub(crate) job: bool,
    pub(crate) enqueued_at: Instant,
    pub(crate) enqueued_at_ms: u64,
}

#[derive(Debug)]
pub(crate) enum WakeBatch {
    Empty,
    All,
    Ids(Vec<WakeEntry>),
}

struct WakeState {
    entries: Vec<WakeEntry>,
    index: HashMap<String, usize>,
    full: bool,
}

/// Producer side of the sync controller wakeup path.
///
/// A capacity-one `mpsc` signal wakes the controller promptly; the bounded
/// dirty set records which persisted sync ids deserve a targeted re-read. The
/// signal itself is only a hint, never authoritative state: the controller
/// reloads the sync record and the scheduler job before deciding anything. A
/// dirty-set overflow (or a non-targeted wake) sets the full flag and the next
/// round performs the full persisted fallback scan instead.
pub(crate) struct SyncWake {
    capacity: usize,
    signal: mpsc::SyncSender<()>,
    state: Mutex<WakeState>,
    signals: AtomicU64,
    signals_coalesced: AtomicU64,
    wake_all_requests: AtomicU64,
    wake_job_requests: AtomicU64,
    wake_record_requests: AtomicU64,
    ids_offered: AtomicU64,
    ids_queued: AtomicU64,
    ids_deduped: AtomicU64,
    ids_dropped: AtomicU64,
    ids_coalesced_by_full: AtomicU64,
    overflows: AtomicU64,
}

impl SyncWake {
    /// Build the shared wake handle together with the receiving end of the
    /// capacity-one signal channel. `capacity` bounds distinct pending ids.
    pub(crate) fn new(capacity: usize) -> (Arc<Self>, mpsc::Receiver<()>) {
        let (signal, receiver) = mpsc::sync_channel::<()>(1);
        (
            Arc::new(Self {
                capacity: capacity.max(1),
                signal,
                state: Mutex::new(WakeState {
                    entries: Vec::new(),
                    index: HashMap::new(),
                    full: false,
                }),
                signals: AtomicU64::new(0),
                signals_coalesced: AtomicU64::new(0),
                wake_all_requests: AtomicU64::new(0),
                wake_job_requests: AtomicU64::new(0),
                wake_record_requests: AtomicU64::new(0),
                ids_offered: AtomicU64::new(0),
                ids_queued: AtomicU64::new(0),
                ids_deduped: AtomicU64::new(0),
                ids_dropped: AtomicU64::new(0),
                ids_coalesced_by_full: AtomicU64::new(0),
                overflows: AtomicU64::new(0),
            }),
            receiver,
        )
    }

    /// Non-blocking coalesced wake used by shutdown. Never panics and never
    /// waits for the controller.
    pub(crate) fn signal(&self) {
        match self.signal.try_send(()) {
            Ok(()) => {
                self.signals.fetch_add(1, Ordering::Relaxed);
            }
            // A pending signal already guarantees a wakeup results; the extra
            // hint is coalesced into that one capacity slot.
            Err(_) => {
                self.signals_coalesced.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// Request a full persisted fallback scan on the next controller round.
    pub(crate) fn wake_all(&self) {
        self.wake_all_requests.fetch_add(1, Ordering::Relaxed);
        if let Ok(mut state) = self.state.lock() {
            let coalesced = state.entries.len() as u64;
            state.entries.clear();
            state.index.clear();
            state.full = true;
            self.ids_coalesced_by_full
                .fetch_add(coalesced, Ordering::Relaxed);
        }
        self.signal();
    }

    /// Coalesce scheduler terminal-state hints for managed sync record ids.
    pub(crate) fn wake_jobs(&self, ids: &[String]) {
        self.wake_job_requests.fetch_add(1, Ordering::Relaxed);
        self.enqueue(ids, true);
    }

    /// Coalesce targeted record hints from management mutations.
    pub(crate) fn wake_records(&self, ids: &[String]) {
        self.wake_record_requests.fetch_add(1, Ordering::Relaxed);
        self.enqueue(ids, false);
    }

    fn enqueue(&self, ids: &[String], job: bool) {
        if ids.is_empty() {
            return;
        }
        let now_ms = unix_ms();
        let mut signal = false;
        if let Ok(mut state) = self.state.lock() {
            let offered = ids.len() as u64;
            self.ids_offered.fetch_add(offered, Ordering::Relaxed);
            if state.full {
                // A full scan is already pending and subsumes every id.
                self.ids_coalesced_by_full
                    .fetch_add(offered, Ordering::Relaxed);
            } else {
                for id in ids {
                    if !crate::config::valid_id(id) {
                        self.ids_dropped.fetch_add(1, Ordering::Relaxed);
                        continue;
                    }
                    if let Some(&index) = state.index.get(id) {
                        self.ids_deduped.fetch_add(1, Ordering::Relaxed);
                        if job {
                            let entry = &mut state.entries[index];
                            if !entry.job {
                                // Prefer the terminal-commit arrival time for
                                // the latency histogram when an API hint was
                                // already pending for the same record.
                                entry.job = true;
                                entry.enqueued_at = Instant::now();
                                entry.enqueued_at_ms = now_ms;
                            }
                        }
                        continue;
                    }
                    if state.entries.len() >= self.capacity {
                        let dropped = state.entries.len() as u64 + 1;
                        state.entries.clear();
                        state.index.clear();
                        state.full = true;
                        self.overflows.fetch_add(1, Ordering::Relaxed);
                        self.ids_dropped.fetch_add(dropped, Ordering::Relaxed);
                        break;
                    }
                    let index = state.entries.len();
                    state.entries.push(WakeEntry {
                        id: id.clone(),
                        job,
                        enqueued_at: Instant::now(),
                        enqueued_at_ms: now_ms,
                    });
                    state.index.insert(id.clone(), index);
                    self.ids_queued.fetch_add(1, Ordering::Relaxed);
                }
            }
            signal = state.full || !state.entries.is_empty();
        }
        if signal {
            self.signal();
        }
    }

    /// Drain the coalesced hints. A full flag wins over individual ids because
    /// the full scan re-reads every persisted record anyway.
    pub(crate) fn take(&self) -> WakeBatch {
        let Ok(mut state) = self.state.lock() else {
            return WakeBatch::Empty;
        };
        if state.full {
            state.full = false;
            state.entries.clear();
            state.index.clear();
            return WakeBatch::All;
        }
        if state.entries.is_empty() {
            return WakeBatch::Empty;
        }
        let entries = std::mem::take(&mut state.entries);
        state.index.clear();
        WakeBatch::Ids(entries)
    }

    /// Bounded observability snapshot for the controller metrics projection.
    pub(crate) fn snapshot(&self) -> Value {
        let (depth, full) = self
            .state
            .lock()
            .map(|state| (state.entries.len(), state.full))
            .unwrap_or((0, false));
        json!({
            "queueCapacity": self.capacity,
            "queueDepth": depth,
            "queueFull": full,
            "queueOverflow": self.overflows.load(Ordering::Relaxed),
            "wakeSignals": self.signals.load(Ordering::Relaxed),
            "wakeSignalsCoalesced": self.signals_coalesced.load(Ordering::Relaxed),
            "wakeAllRequests": self.wake_all_requests.load(Ordering::Relaxed),
            "wakeJobRequests": self.wake_job_requests.load(Ordering::Relaxed),
            "wakeRecordRequests": self.wake_record_requests.load(Ordering::Relaxed),
            "wakeIdsOffered": self.ids_offered.load(Ordering::Relaxed),
            "wakeIdsQueued": self.ids_queued.load(Ordering::Relaxed),
            "wakeIdsDeduped": self.ids_deduped.load(Ordering::Relaxed),
            "wakeIdsDropped": self.ids_dropped.load(Ordering::Relaxed),
            "wakeIdsCoalescedByFull": self.ids_coalesced_by_full.load(Ordering::Relaxed),
        })
    }
}

pub(crate) fn unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}
