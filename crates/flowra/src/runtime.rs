use crate::Role;
use crate::console::{Command, PluginRef, PluginSubmit, Submit};
use crate::control::Control;
use crate::dispatch::{AlgorithmRef, DEFAULT_POOL, Placement, Priority, UnitResources};
use crate::plugin::{Package, PluginError, PluginRecord, RunPayload, load_payload};
use crate::queue::PendingJobs;
use serde_json::{Value, json};
use std::path::Path;
use std::sync::{Arc, Mutex, mpsc};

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
    pub sync_wake: Mutex<Option<mpsc::SyncSender<()>>>,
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

    pub(crate) fn install_sync_wake(&self, sender: mpsc::SyncSender<()>) -> bool {
        self.sync_wake
            .lock()
            .map(|mut slot| {
                *slot = Some(sender);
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
            && let Some(sender) = slot.as_ref()
        {
            let _ = sender.try_send(());
        }
    }

    pub fn has_dispatch(&self) -> bool {
        self.control
            .as_ref()
            .is_some_and(|control| control.dispatch.is_some())
    }

    pub fn has_plugins(&self) -> bool {
        self.control
            .as_ref()
            .is_some_and(|control| control.plugins.is_some())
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
        "installedAtMs": record.installed_at_ms,
    });
    if let Some(level) = record.manifest.output_level {
        summary["outputLevel"] = json!(level);
    }
    summary
}

pub(crate) fn unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}
