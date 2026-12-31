//! T12 local runtime registry.
//!
//! The registry is the single bounded, observable projection of plugin code
//! that a Worker has actually loaded for running tasks. It is deliberately
//! separate from the installed catalog and the registered (schedulable)
//! artifact list:
//!
//! * catalog records live on disk and may be shared/persisted;
//! * registered artifacts are only an advertisement of what a Worker may run;
//! * entries here exist only while a real task holds a reference, plus a
//!   short, bounded release grace so a just-finished task can reuse a compiled
//!   WASM module without keeping code resident between tasks.
//!
//! Compiled WASM modules are immutable and may be reused by tasks of the same
//! Worker for the same fixed artifact. Guest instances, native processes,
//! credential environments, resource quotas and task state are never shared
//! across tasks. A native process is always spawned per task invocation.

use super::PluginError;
use super::manifest::PluginArtifact;
use super::runtime::CompiledModule;
use crate::dispatch::Allocation;
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};
use sysinfo::{Pid, ProcessRefreshKind, ProcessesToUpdate, System};

pub(crate) const DEFAULT_MAX_ARTIFACTS: usize = 32;
pub(crate) const DEFAULT_MAX_MODULE_BYTES: usize = 64 * 1024 * 1024;
pub(crate) const DEFAULT_MAX_INSTANCES: usize = 64;
pub(crate) const DEFAULT_RELEASE_GRACE_MS: u64 = 1_500;
const MAX_EVENTS: usize = 128;
const MAX_RELEASES: usize = 32;
const MAX_REFERENCES_PER_ARTIFACT: usize = 256;

fn default_max_artifacts() -> u32 {
    DEFAULT_MAX_ARTIFACTS as u32
}
fn default_max_module_bytes() -> u64 {
    DEFAULT_MAX_MODULE_BYTES as u64
}
fn default_max_instances() -> u32 {
    DEFAULT_MAX_INSTANCES as u32
}
fn default_release_grace_ms() -> u64 {
    DEFAULT_RELEASE_GRACE_MS
}

/// Worker configuration for the bounded runtime cache. Production defaults are
/// intentionally small: this cache is for active task code and a short release
/// grace, not a second catalog or an all-plugins preload.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct RuntimeSettings {
    #[serde(default = "default_max_artifacts")]
    pub(crate) max_artifacts: u32,
    #[serde(default = "default_max_module_bytes")]
    pub(crate) max_module_bytes: u64,
    #[serde(default = "default_max_instances")]
    pub(crate) max_instances: u32,
    #[serde(default = "default_release_grace_ms")]
    pub(crate) release_grace_ms: u64,
}

impl Default for RuntimeSettings {
    fn default() -> Self {
        Self {
            max_artifacts: default_max_artifacts(),
            max_module_bytes: default_max_module_bytes(),
            max_instances: default_max_instances(),
            release_grace_ms: default_release_grace_ms(),
        }
    }
}

impl RuntimeSettings {
    pub(crate) fn limits(&self) -> Result<RuntimeLimits, &'static str> {
        if !(1..=256).contains(&self.max_artifacts) {
            return Err("runtime.max_artifacts must be between 1 and 256");
        }
        if !(1024 * 1024..=1024 * 1024 * 1024).contains(&self.max_module_bytes) {
            return Err("runtime.max_module_bytes must be between 1 MiB and 1 GiB");
        }
        if !(1..=512).contains(&self.max_instances) {
            return Err("runtime.max_instances must be between 1 and 512");
        }
        if !(100..=60_000).contains(&self.release_grace_ms) {
            return Err("runtime.release_grace_ms must be between 100 and 60000");
        }
        Ok(RuntimeLimits {
            max_artifacts: self.max_artifacts as usize,
            max_module_bytes: self.max_module_bytes as usize,
            max_instances: self.max_instances as usize,
            release_grace_ms: self.release_grace_ms,
        })
    }
}

#[derive(Clone, Debug)]
pub(crate) struct RuntimeLimits {
    pub(crate) max_artifacts: usize,
    pub(crate) max_module_bytes: usize,
    pub(crate) max_instances: usize,
    pub(crate) release_grace_ms: u64,
}

impl Default for RuntimeLimits {
    fn default() -> Self {
        Self {
            max_artifacts: DEFAULT_MAX_ARTIFACTS,
            max_module_bytes: DEFAULT_MAX_MODULE_BYTES,
            max_instances: DEFAULT_MAX_INSTANCES,
            release_grace_ms: DEFAULT_RELEASE_GRACE_MS,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct ArtifactKey {
    id: String,
    version: String,
    digest: String,
}

impl ArtifactKey {
    fn of(artifact: &PluginArtifact) -> Self {
        Self {
            id: artifact.id.clone(),
            version: artifact.version.clone(),
            digest: artifact.digest.clone(),
        }
    }
    fn value(&self) -> Value {
        json!({"id": self.id, "version": self.version, "digest": self.digest})
    }
}

#[derive(Clone, Debug)]
struct JobReference {
    count: u32,
    allocations: BTreeSet<Allocation>,
    first_used_at_ms: u64,
    last_used_at_ms: u64,
}

#[derive(Clone, Debug)]
struct InstanceRecord {
    instance_id: u64,
    kind: &'static str,
    job_id: String,
    allocation: Option<Allocation>,
    operation: String,
    module_id: Option<u64>,
    pid: Option<u32>,
    state: &'static str,
    started_at_ms: u64,
    ready_at_ms: u64,
    last_used_at_ms: u64,
    rss_bytes: Option<u64>,
    worker_rss_bytes: Option<u64>,
    calls: u64,
    module_load_us: u64,
    instance_start_us: u64,
    load_us: u64,
    isolation: Option<String>,
}

impl InstanceRecord {
    fn value(&self) -> Value {
        json!({
            "instanceId": self.instance_id,
            "kind": self.kind,
            "jobId": self.job_id,
            "allocation": self.allocation,
            "operation": self.operation,
            "moduleId": self.module_id,
            "pid": self.pid,
            "state": self.state,
            "startedAtMs": self.started_at_ms,
            "readyAtMs": self.ready_at_ms,
            "lastUsedAtMs": self.last_used_at_ms,
            "rssBytes": self.rss_bytes,
            "workerRssBytes": self.worker_rss_bytes,
            "calls": self.calls,
            "moduleLoadMs": ms(self.module_load_us),
            "instanceStartMs": ms(self.instance_start_us),
            "loadDurationMs": ms(self.load_us),
            "loadDurationUs": self.load_us,
            "isolation": self.isolation,
        })
    }
}

#[derive(Clone)]
struct Entry {
    artifact: PluginArtifact,
    execution: &'static str,
    loaded_at_ms: u64,
    last_used_at_ms: u64,
    released_at_ms: Option<u64>,
    release_due_at_ms: Option<u64>,
    load_us: u64,
    module: Option<Arc<CompiledModule>>,
    module_id: Option<u64>,
    module_uses: u64,
    reuse_count: u64,
    references: BTreeMap<String, JobReference>,
    instances: BTreeMap<u64, InstanceRecord>,
    total_calls: u64,
    failures: u64,
}

impl Entry {
    fn releasing(&self) -> bool {
        self.references.is_empty()
    }
    fn reference_count(&self) -> u32 {
        self.references
            .values()
            .map(|reference| reference.count)
            .sum()
    }
    fn value(&self) -> Value {
        let references: Vec<Value> = self
            .references
            .iter()
            .map(|(job_id, reference)| {
                json!({
                    "jobId": job_id,
                    "count": reference.count,
                    "allocations": reference.allocations,
                    "firstUsedAtMs": reference.first_used_at_ms,
                    "lastUsedAtMs": reference.last_used_at_ms,
                })
            })
            .collect();
        let instances: Vec<Value> = self.instances.values().map(InstanceRecord::value).collect();
        let processes: Vec<Value> = self
            .instances
            .values()
            .filter(|instance| instance.pid.is_some())
            .map(InstanceRecord::value)
            .collect();
        json!({
            "id": self.artifact.id,
            "version": self.artifact.version,
            "digest": self.artifact.digest,
            "execution": self.execution,
            "state": if self.releasing() { "releasing" } else { "loaded" },
            "loadedAtMs": self.loaded_at_ms,
            "lastUsedAtMs": self.last_used_at_ms,
            "releasedAtMs": self.released_at_ms,
            "releaseDueAtMs": self.release_due_at_ms,
            "loadDurationMs": ms(self.load_us),
            "loadDurationUs": self.load_us,
            "moduleLoadDurationMs": self.module.as_ref().map(|module| ms(module.timing().load_us)),
            "moduleBytes": self.module.as_ref().map(|module| module.timing().wasm_bytes),
            "moduleId": self.module_id,
            "moduleUses": self.module_uses,
            "reuseCount": self.reuse_count,
            "referenceCount": self.reference_count(),
            "references": references,
            "instances": instances,
            "processes": processes,
            "totalCalls": self.total_calls,
            "failures": self.failures,
            "stateReason": self.released_at_ms.map(|_| "last_reference_released"),
        })
    }
}

#[derive(Default)]
struct Inner {
    entries: BTreeMap<ArtifactKey, Entry>,
    releases: VecDeque<Value>,
    events: VecDeque<Value>,
    next_id: u64,
    total_loads: u64,
    total_releases: u64,
    total_failures: u64,
    total_cache_evictions: u64,
    resets: u64,
}

impl Inner {
    fn id(&mut self) -> u64 {
        self.next_id = self.next_id.saturating_add(1);
        self.next_id
    }
    fn event(&mut self, value: Value) {
        if self.events.len() >= MAX_EVENTS {
            self.events.pop_front();
        }
        self.events.push_back(value);
    }
    fn release(&mut self, value: Value) {
        if self.releases.len() >= MAX_RELEASES {
            self.releases.pop_front();
        }
        self.total_releases = self.total_releases.saturating_add(1);
        self.releases.push_back(value);
    }
    fn resident_module_bytes(&self) -> usize {
        self.entries
            .values()
            .filter_map(|entry| entry.module.as_ref())
            .map(|module| module.timing().wasm_bytes)
            .sum()
    }
    fn active_instances(&self) -> usize {
        self.entries
            .values()
            .map(|entry| entry.instances.len())
            .sum()
    }
    fn sweep(&mut self, now: u64) {
        let expired: Vec<ArtifactKey> = self
            .entries
            .iter()
            .filter(|(_, entry)| {
                entry.references.is_empty() && entry.release_due_at_ms.is_some_and(|due| due <= now)
            })
            .map(|(key, _)| key.clone())
            .collect();
        for key in expired {
            if self.entries.remove(&key).is_some() {
                self.event(json!({
                    "atMs": now,
                    "event": "plugin_unloaded",
                    "reason": "release_grace_elapsed",
                    "artifact": key.value(),
                }));
            }
        }
    }
    /// Evict a released entry even before its grace elapsed to make room for
    /// active task code. Active entries are never evicted.
    fn evict_releasing(&mut self, now: u64) -> bool {
        let candidate = self
            .entries
            .iter()
            .filter(|(_, entry)| entry.references.is_empty())
            .min_by_key(|(_, entry)| entry.released_at_ms.unwrap_or(0))
            .map(|(key, _)| key.clone());
        let Some(key) = candidate else {
            return false;
        };
        self.entries.remove(&key);
        self.total_cache_evictions = self.total_cache_evictions.saturating_add(1);
        self.event(json!({
            "atMs": now,
            "event": "cache_evicted",
            "reason": "capacity_pressure",
            "artifact": key.value(),
        }));
        true
    }
}

pub(crate) struct RuntimeRegistry {
    inner: Mutex<Inner>,
    limits: RuntimeLimits,
}

impl RuntimeRegistry {
    pub(crate) fn new(limits: RuntimeLimits) -> Self {
        Self {
            inner: Mutex::new(Inner::default()),
            limits,
        }
    }

    /// Remove every current load and instance. Used when a Worker session is
    /// replaced (reload/disconnect/new instance) so a reconnect cannot keep
    /// stale code or task references resident. Live tasks are aborted by the
    /// executor before this call; dropping a load handle is idempotent.
    pub(crate) fn reset(&self, reason: &str) {
        let now = now_ms();
        let Ok(mut inner) = self.inner.lock() else {
            return;
        };
        inner.sweep(now);
        let keys: Vec<ArtifactKey> = inner.entries.keys().cloned().collect();
        for key in keys {
            let Some(entry) = inner.entries.remove(&key) else {
                continue;
            };
            let record = release_record(&entry, &key, now, reason, None);
            inner.release(record);
        }
        inner.resets = inner.resets.saturating_add(1);
        let remaining = inner.entries.len();
        inner.event(json!({
            "atMs": now,
            "event": "runtime_reset",
            "reason": reason,
            "entries": remaining,
        }));
    }

    /// Begin one real load (compile/validate a WASM module on first use) and
    /// add a task reference. The returned guard releases exactly one reference
    /// on drop; callers must mark `complete` or `fail`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn begin(
        self: &Arc<Self>,
        artifact: &PluginArtifact,
        execution: &'static str,
        job_id: &str,
        allocation: Option<&Allocation>,
        operation: &str,
        permissions: &[String],
        wasm: Option<&[u8]>,
    ) -> Result<RuntimeLoad, PluginError> {
        let now = now_ms();
        let key = ArtifactKey::of(artifact);
        let worker_rss_before = process_rss_bytes();
        let mut inner = self
            .inner
            .lock()
            .map_err(|_| PluginError::new("runtime_unavailable"))?;
        inner.sweep(now);
        let mut module_load_us = 0;
        let mut module_id = None;
        let existing = inner.entries.get(&key).map(|entry| {
            (
                entry.execution,
                entry.module.is_some(),
                entry.references.len(),
                entry.references.contains_key(job_id),
                entry.releasing(),
            )
        });
        if let Some((existing_execution, has_module, reference_kinds, has_job, was_releasing)) =
            existing
        {
            if existing_execution != execution {
                return Err(PluginError::new("runtime_execution_mismatch"));
            }
            if reference_kinds >= MAX_REFERENCES_PER_ARTIFACT && !has_job {
                return Err(PluginError::new("runtime_reference_limit_exceeded"));
            }
            let mut replacement = None;
            if let Some(bytes) = wasm
                && !has_module
            {
                // A malformed catalog entry must not silently load as native.
                replacement = Some(Arc::new(compile_event(
                    &mut inner,
                    &key,
                    bytes,
                    permissions,
                    now,
                )?));
            }
            if replacement.is_some() {
                module_id = Some(inner.id());
            }
            let entry = inner.entries.get_mut(&key).expect("existing runtime entry");
            if let Some(module) = replacement {
                module_load_us = module.timing().load_us;
                entry.module_id = module_id;
                entry.load_us = module_load_us;
                entry.module = Some(module);
            }
            if was_releasing {
                entry.released_at_ms = None;
                entry.release_due_at_ms = None;
                entry.loaded_at_ms = now;
                entry.reuse_count = entry.reuse_count.saturating_add(1);
            }
            entry.module_uses = entry.module_uses.saturating_add(1);
            let reference = entry
                .references
                .entry(job_id.to_owned())
                .or_insert_with(|| JobReference {
                    count: 0,
                    allocations: BTreeSet::new(),
                    first_used_at_ms: now,
                    last_used_at_ms: now,
                });
            reference.count = reference.count.saturating_add(1);
            if let Some(allocation) = allocation {
                reference.allocations.insert(allocation.clone());
            }
            reference.last_used_at_ms = now;
            entry.last_used_at_ms = now;
            module_id = if module_id.is_some() {
                module_id
            } else {
                entry.module_id
            };
            let event = json!({
                "atMs": now,
                "event": if was_releasing { "plugin_reused" } else { "plugin_reference_added" },
                "artifact": key.value(),
                "jobId": job_id,
            });
            inner.event(event);
        } else {
            // New resident entry: enforce both bounded cache dimensions.
            if inner.entries.len() >= self.limits.max_artifacts {
                while inner.entries.len() >= self.limits.max_artifacts && inner.evict_releasing(now)
                {
                }
            }
            if inner.entries.len() >= self.limits.max_artifacts {
                inner.event(json!({
                    "atMs": now,
                    "event": "load_failed",
                    "error": "runtime_cache_capacity_exceeded",
                    "artifact": key.value(),
                    "jobId": job_id,
                }));
                return Err(PluginError::new("runtime_cache_capacity_exceeded"));
            }
            let compiled = match wasm {
                Some(bytes) => {
                    if bytes.len() > self.limits.max_module_bytes {
                        inner.event(json!({
                            "atMs": now,
                            "event": "load_failed",
                            "error": "runtime_cache_capacity_exceeded",
                            "artifact": key.value(),
                            "jobId": job_id,
                        }));
                        return Err(PluginError::new("runtime_cache_capacity_exceeded"));
                    }
                    while inner.resident_module_bytes() + bytes.len() > self.limits.max_module_bytes
                        && inner.evict_releasing(now)
                    {}
                    if inner.resident_module_bytes() + bytes.len() > self.limits.max_module_bytes {
                        inner.event(json!({
                            "atMs": now,
                            "event": "load_failed",
                            "error": "runtime_cache_capacity_exceeded",
                            "artifact": key.value(),
                            "jobId": job_id,
                        }));
                        return Err(PluginError::new("runtime_cache_capacity_exceeded"));
                    }
                    let compiled = compile_event(&mut inner, &key, bytes, permissions, now)?;
                    Some(Arc::new(compiled))
                }
                None => None,
            };
            module_load_us = compiled
                .as_ref()
                .map(|module| module.timing().load_us)
                .unwrap_or(0);
            module_id = compiled.as_ref().map(|_| inner.id());
            let mut references = BTreeMap::new();
            let mut allocations = BTreeSet::new();
            if let Some(allocation) = allocation {
                allocations.insert(allocation.clone());
            }
            references.insert(
                job_id.to_owned(),
                JobReference {
                    count: 1,
                    allocations,
                    first_used_at_ms: now,
                    last_used_at_ms: now,
                },
            );
            let entry = Entry {
                artifact: artifact.clone(),
                execution,
                loaded_at_ms: now,
                last_used_at_ms: now,
                released_at_ms: None,
                release_due_at_ms: None,
                load_us: compiled
                    .as_ref()
                    .map(|module| module.timing().load_us)
                    .unwrap_or(0),
                module: compiled,
                module_id,
                module_uses: 1,
                reuse_count: 0,
                references,
                instances: BTreeMap::new(),
                total_calls: 0,
                failures: 0,
            };
            inner.entries.insert(key.clone(), entry);
            inner.total_loads = inner.total_loads.saturating_add(1);
            inner.event(json!({
                "atMs": now,
                "event": "plugin_loaded",
                "artifact": key.value(),
                "jobId": job_id,
                "execution": execution,
                "moduleId": module_id,
                "loadDurationMs": ms(module_load_us),
            }));
        }
        if inner.active_instances() >= self.limits.max_instances {
            // Undo the reference added above; no instance may be created.
            if let Some(entry) = inner.entries.get_mut(&key)
                && let Some(reference) = entry.references.get_mut(job_id)
            {
                reference.count = reference.count.saturating_sub(1);
                if reference.count == 0 {
                    entry.references.remove(job_id);
                }
            }
            inner.event(json!({
                "atMs": now,
                "event": "load_failed",
                "error": "runtime_instance_limit_exceeded",
                "artifact": key.value(),
                "jobId": job_id,
            }));
            return Err(PluginError::new("runtime_instance_limit_exceeded"));
        }
        let load_id = inner.id();
        Ok(RuntimeLoad {
            registry: self.clone(),
            key,
            load_id,
            job_id: job_id.to_owned(),
            allocation: allocation.cloned(),
            operation: operation.to_owned(),
            started_at_ms: now,
            module_load_us,
            module_id,
            worker_rss_before,
            instances: Vec::new(),
            outcome: None,
            error: None,
        })
    }

    pub(crate) fn snapshot(&self) -> Value {
        let now = now_ms();
        let Ok(mut inner) = self.inner.lock() else {
            return json!({
                "available": false,
                "state": "unavailable",
                "reason": "registry_unavailable",
                "generatedAtMs": now,
            });
        };
        inner.sweep(now);
        let mut artifacts = Vec::new();
        let mut modules = Vec::new();
        let mut instances = Vec::new();
        let mut processes = Vec::new();
        let mut active_instances = 0usize;
        let mut releasing = 0usize;
        for entry in inner.entries.values() {
            let value = entry.value();
            if let Some(module) = &entry.module {
                modules.push(json!({
                    "moduleId": entry.module_id,
                    "id": entry.artifact.id,
                    "version": entry.artifact.version,
                    "digest": entry.artifact.digest,
                    "bytes": module.timing().wasm_bytes,
                    "loadedAtMs": entry.loaded_at_ms,
                    "loadDurationMs": ms(module.timing().load_us),
                    "loadDurationUs": module.timing().load_us,
                    "uses": entry.module_uses,
                    "state": if entry.releasing() { "releasing" } else { "loaded" },
                }));
            }
            for instance in entry.instances.values() {
                active_instances += 1;
                let item = instance.value();
                if instance.pid.is_some() {
                    processes.push(item.clone());
                }
                instances.push(item);
            }
            if entry.releasing() {
                releasing += 1;
            }
            artifacts.push(value);
        }
        let active_references: u32 = inner.entries.values().map(Entry::reference_count).sum();
        let state = if active_references > 0 {
            "active"
        } else if !inner.entries.is_empty() {
            "releasing"
        } else {
            "idle"
        };
        json!({
            "available": true,
            "state": state,
            "generatedAtMs": now,
            "limits": {
                "maxArtifacts": self.limits.max_artifacts,
                "maxModuleBytes": self.limits.max_module_bytes,
                "maxInstances": self.limits.max_instances,
                "releaseGraceMs": self.limits.release_grace_ms,
            },
            "residentArtifacts": inner.entries.len(),
            "loadedArtifacts": inner.entries.len().saturating_sub(releasing),
            "releasingArtifacts": releasing,
            "activeReferences": active_references,
            "activeInstances": active_instances,
            "activeProcesses": processes.len(),
            "moduleCount": modules.len(),
            "residentModuleBytes": inner.resident_module_bytes(),
            "workerRssBytes": process_rss_bytes(),
            "artifacts": artifacts,
            "modules": modules,
            "instances": instances,
            "processes": processes,
            "releases": inner.releases.iter().cloned().collect::<Vec<_>>(),
            "events": inner.events.iter().cloned().collect::<Vec<_>>(),
            "counters": {
                "totalLoads": inner.total_loads,
                "totalReleases": inner.total_releases,
                "totalFailures": inner.total_failures,
                "totalCacheEvictions": inner.total_cache_evictions,
                "resets": inner.resets,
            },
            "note": "仅反映本 Worker 当前真实加载的 WASM 模块/实例与受控原生进程；注册目录不是已加载清单。最后一个任务释放后，条目在 releaseGraceMs 内进入 releasing 并归零；失败/中止立即清理。",
        })
    }
}

fn compile_event(
    inner: &mut Inner,
    key: &ArtifactKey,
    wasm: &[u8],
    permissions: &[String],
    now: u64,
) -> Result<CompiledModule, PluginError> {
    match CompiledModule::compile(wasm, permissions) {
        Ok(module) => Ok(module),
        Err(error) => {
            inner.total_failures = inner.total_failures.saturating_add(1);
            inner.event(json!({
                "atMs": now,
                "event": "load_failed",
                "error": error.code,
                "artifact": key.value(),
            }));
            Err(error)
        }
    }
}

fn release_record(
    entry: &Entry,
    key: &ArtifactKey,
    now: u64,
    reason: &str,
    error: Option<&str>,
) -> Value {
    let processes = entry
        .instances
        .values()
        .filter(|instance| instance.pid.is_some())
        .count();
    let instances = entry.instances.len();
    let max_rss = entry
        .instances
        .values()
        .filter_map(|instance| instance.rss_bytes)
        .max();
    json!({
        "atMs": now,
        "releasedAtMs": now,
        "reason": reason,
        "error": error,
        "artifact": key.value(),
        "jobIds": entry.references.keys().cloned().collect::<Vec<_>>(),
        "references": entry.reference_count(),
        "loadDurationMs": ms(entry.load_us),
        "moduleId": entry.module_id,
        "moduleBytes": entry.module.as_ref().map(|module| module.timing().wasm_bytes),
        "instances": instances,
        "processes": processes,
        "peakRssBytes": max_rss,
        "totalCalls": entry.total_calls,
        "failures": entry.failures,
    })
}

/// One task's hold on a runtime artifact. Every active call/process owns one
/// reference; dropping it releases exactly that reference.
pub(crate) struct RuntimeLoad {
    registry: Arc<RuntimeRegistry>,
    key: ArtifactKey,
    load_id: u64,
    job_id: String,
    allocation: Option<Allocation>,
    operation: String,
    started_at_ms: u64,
    module_load_us: u64,
    module_id: Option<u64>,
    worker_rss_before: Option<u64>,
    instances: Vec<u64>,
    outcome: Option<&'static str>,
    error: Option<String>,
}

impl RuntimeLoad {
    pub(crate) fn compiled_module(&self) -> Option<Arc<CompiledModule>> {
        let inner = self.registry.inner.lock().ok()?;
        inner.entries.get(&self.key)?.module.clone()
    }

    pub(crate) fn complete(&mut self) {
        if self.outcome.is_none() {
            self.outcome = Some("released");
        }
    }

    pub(crate) fn fail(&mut self, code: &str) {
        if self.outcome.is_none() {
            self.outcome = Some("failed");
            self.error = Some(code.chars().take(80).collect());
        }
    }

    /// Record a WASM instance after its fresh store was instantiated and the
    /// guest start function ran. The instance is removed from the active list
    /// when `finish_instance` is called or when this guard is dropped.
    pub(crate) fn wasm_started(&mut self, ready_us: u64, rss_after: Option<u64>) -> Option<u64> {
        let now = now_ms();
        let mut inner = self.registry.inner.lock().ok()?;
        let instance_id = inner.next_id.saturating_add(1);
        inner.next_id = instance_id;
        let entry = inner.entries.get_mut(&self.key)?;
        let rss = match (self.worker_rss_before, rss_after) {
            (Some(before), Some(after)) if after >= before => Some(after - before),
            (Some(_), Some(_)) => Some(0),
            _ => None,
        };
        let record = InstanceRecord {
            instance_id,
            kind: "wasm",
            job_id: self.job_id.clone(),
            allocation: self.allocation.clone(),
            operation: self.operation.clone(),
            module_id: self.module_id,
            pid: None,
            state: "running",
            started_at_ms: now,
            ready_at_ms: now,
            last_used_at_ms: now,
            rss_bytes: rss,
            worker_rss_bytes: rss_after,
            calls: 0,
            module_load_us: self.module_load_us,
            instance_start_us: ready_us,
            load_us: self.module_load_us.saturating_add(ready_us),
            isolation: Some("wasm-store".to_owned()),
        };
        entry.instances.insert(instance_id, record);
        entry.total_calls = entry.total_calls.saturating_add(1);
        entry.last_used_at_ms = now;
        self.instances.push(instance_id);
        inner.event(json!({
            "atMs": now,
            "event": "instance_started",
            "artifact": self.key.value(),
            "jobId": self.job_id,
            "instanceId": instance_id,
            "kind": "wasm",
            "loadDurationMs": ms(self.module_load_us.saturating_add(ready_us)),
        }));
        Some(instance_id)
    }

    pub(crate) fn process_started(&mut self, pid: u32, isolation: &str) -> Option<u64> {
        let now = now_ms();
        let mut inner = self.registry.inner.lock().ok()?;
        let instance_id = {
            inner.next_id = inner.next_id.saturating_add(1);
            inner.next_id
        };
        let entry = inner.entries.get_mut(&self.key)?;
        let load_us = now.saturating_sub(self.started_at_ms).saturating_mul(1000);
        let record = InstanceRecord {
            instance_id,
            kind: "native",
            job_id: self.job_id.clone(),
            allocation: self.allocation.clone(),
            operation: self.operation.clone(),
            module_id: None,
            pid: Some(pid),
            state: "running",
            started_at_ms: self.started_at_ms,
            ready_at_ms: now,
            last_used_at_ms: now,
            rss_bytes: None,
            worker_rss_bytes: None,
            calls: 0,
            module_load_us: 0,
            instance_start_us: load_us,
            load_us,
            isolation: Some(isolation.chars().take(40).collect()),
        };
        entry.instances.insert(instance_id, record);
        entry.last_used_at_ms = now;
        self.instances.push(instance_id);
        inner.event(json!({
            "atMs": now,
            "event": "process_started",
            "artifact": self.key.value(),
            "jobId": self.job_id,
            "instanceId": instance_id,
            "pid": pid,
            "isolation": isolation,
        }));
        Some(instance_id)
    }

    /// Update RSS/calls while a process is running (for example a continuous
    /// source between rounds). Missing measurements remain null.
    pub(crate) fn instance_progress(
        &mut self,
        instance_id: u64,
        rss_bytes: Option<u64>,
        calls: Option<u64>,
    ) {
        let now = now_ms();
        let Ok(mut inner) = self.registry.inner.lock() else {
            return;
        };
        let Some(entry) = inner.entries.get_mut(&self.key) else {
            return;
        };
        let Some(instance) = entry.instances.get_mut(&instance_id) else {
            return;
        };
        if let Some(rss) = rss_bytes {
            instance.rss_bytes = Some(rss);
        }
        if let Some(calls) = calls {
            instance.calls = calls;
        }
        instance.last_used_at_ms = now;
        entry.last_used_at_ms = now;
    }

    pub(crate) fn finish_instance(
        &mut self,
        instance_id: u64,
        rss_bytes: Option<u64>,
        calls: Option<u64>,
        state: &'static str,
    ) {
        let now = now_ms();
        let Ok(mut inner) = self.registry.inner.lock() else {
            return;
        };
        let finished = {
            let Some(entry) = inner.entries.get_mut(&self.key) else {
                return;
            };
            let Some(mut instance) = entry.instances.remove(&instance_id) else {
                return;
            };
            if let Some(rss) = rss_bytes {
                instance.rss_bytes = Some(rss);
            }
            if let Some(calls) = calls {
                instance.calls = calls;
            }
            instance.last_used_at_ms = now;
            instance.state = state;
            (
                instance.pid,
                instance.kind,
                instance.rss_bytes,
                instance.load_us,
                instance.calls,
            )
        };
        self.instances.retain(|id| *id != instance_id);
        inner.event(json!({
            "atMs": now,
            "event": "instance_stopped",
            "artifact": self.key.value(),
            "jobId": self.job_id,
            "instanceId": instance_id,
            "kind": finished.1,
            "pid": finished.0,
            "state": state,
            "rssBytes": finished.2,
            "loadDurationMs": ms(finished.3),
            "calls": finished.4,
        }));
    }
}

impl Drop for RuntimeLoad {
    fn drop(&mut self) {
        let now = now_ms();
        let outcome = self.outcome.unwrap_or("aborted");
        let Ok(mut inner) = self.registry.inner.lock() else {
            return;
        };
        let pending: Vec<u64> = std::mem::take(&mut self.instances);
        let mut last_release = false;
        let mut release = None;
        let mut events: Vec<Value> = Vec::new();
        {
            let Some(entry) = inner.entries.get_mut(&self.key) else {
                return;
            };
            let mut removed_instances = Vec::new();
            for instance_id in pending {
                if let Some(mut instance) = entry.instances.remove(&instance_id) {
                    instance.state = if outcome == "failed" {
                        "failed"
                    } else {
                        "aborted"
                    };
                    instance.last_used_at_ms = now;
                    removed_instances.push(instance);
                }
            }
            let mut job_empty = false;
            if let Some(reference) = entry.references.get_mut(&self.job_id) {
                reference.count = reference.count.saturating_sub(1);
                if reference.count == 0 {
                    entry.references.remove(&self.job_id);
                    job_empty = true;
                }
            }
            let failed = outcome == "failed";
            if failed {
                entry.failures = entry.failures.saturating_add(1);
            }
            entry.last_used_at_ms = now;
            if entry.references.is_empty() {
                last_release = true;
                entry.released_at_ms = Some(now);
                entry.release_due_at_ms = if outcome == "released" {
                    Some(now.saturating_add(self.registry.limits.release_grace_ms))
                } else {
                    Some(now)
                };
                release = Some(release_record(
                    entry,
                    &self.key,
                    now,
                    outcome,
                    self.error.as_deref(),
                ));
            } else if job_empty {
                events.push(json!({
                    "atMs": now,
                    "event": "job_reference_released",
                    "artifact": self.key.value(),
                    "jobId": self.job_id,
                }));
            }
            // Active process records aborted by a dropped guard must not leak
            // into the snapshot; keep a compact event for diagnosis.
            for instance in removed_instances {
                events.push(json!({
                    "atMs": now,
                    "event": "instance_stopped",
                    "artifact": self.key.value(),
                    "jobId": self.job_id,
                    "instanceId": instance.instance_id,
                    "kind": instance.kind,
                    "pid": instance.pid,
                    "state": instance.state,
                    "rssBytes": instance.rss_bytes,
                    "loadDurationMs": ms(instance.load_us),
                }));
            }
        }
        for event in events {
            inner.event(event);
        }
        if outcome == "failed" {
            inner.total_failures = inner.total_failures.saturating_add(1);
        }
        if last_release {
            if let Some(record) = release {
                inner.release(record);
            }
            if outcome == "released" {
                inner.event(json!({
                    "atMs": now,
                    "event": "plugin_released",
                    "artifact": self.key.value(),
                    "jobId": self.job_id,
                    "loadId": self.load_id,
                }));
            } else {
                inner.entries.remove(&self.key);
                inner.event(json!({
                    "atMs": now,
                    "event": "plugin_unloaded",
                    "reason": if outcome == "failed" { "load_failed" } else { "aborted" },
                    "artifact": self.key.value(),
                    "jobId": self.job_id,
                    "error": self.error,
                }));
            }
        }
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(u64::MAX as u128) as u64)
        .unwrap_or(0)
}

fn ms(us: u64) -> u64 {
    if us == 0 { 0 } else { us.div_ceil(1000) }
}

/// Current resident set of the Worker process. Used only as a measured
/// baseline for WASM instance deltas and for the snapshot headline; it is not
/// attributed to a guest as if it were a native process's own memory.
pub(crate) fn process_rss_bytes() -> Option<u64> {
    let mut system = System::new().ok()?;
    let pid = Pid::from_u32(std::process::id());
    system.refresh_processes_specifics(
        ProcessesToUpdate::Some(&[pid]),
        true,
        ProcessRefreshKind::nothing().with_memory(),
    );
    system.process(pid).map(|process| process.memory())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    fn make_artifact(id: &str, version: &str, digest: &str) -> PluginArtifact {
        PluginArtifact {
            id: id.into(),
            version: version.into(),
            digest: digest.into(),
        }
    }

    fn normalize() -> Vec<u8> {
        include_bytes!("../../../../examples/plugins/normalize/plugin.wasm").to_vec()
    }

    fn make_registry(limits: RuntimeLimits) -> Arc<RuntimeRegistry> {
        Arc::new(RuntimeRegistry::new(limits))
    }

    #[test]
    fn reference_counting_keeps_code_until_the_last_task_releases_and_bounds_release() {
        let registry = make_registry(RuntimeLimits {
            release_grace_ms: 25,
            ..Default::default()
        });
        let wasm = normalize();
        let artifact = make_artifact("org.flowra.example.normalize", "0.1.0", &"a".repeat(64));
        let mut first = registry
            .begin(
                &artifact,
                "wasm",
                "job-a",
                None,
                "transform",
                &[],
                Some(&wasm),
            )
            .unwrap();
        assert!(first.compiled_module().is_some());
        let mut second = registry
            .begin(
                &artifact,
                "wasm",
                "job-b",
                None,
                "transform",
                &[],
                Some(&wasm),
            )
            .unwrap();
        assert!(second.compiled_module().is_some());
        let snapshot = registry.snapshot();
        assert_eq!(snapshot["loadedArtifacts"], 1);
        assert_eq!(snapshot["activeReferences"], 2);
        assert_eq!(
            snapshot["artifacts"][0]["references"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        assert_eq!(snapshot["artifacts"][0]["moduleUses"], 2);

        first.complete();
        drop(first);
        let snapshot = registry.snapshot();
        assert_eq!(snapshot["state"], "active");
        assert_eq!(snapshot["loadedArtifacts"], 1);
        assert_eq!(snapshot["activeReferences"], 1);
        assert_eq!(snapshot["artifacts"][0]["references"][0]["jobId"], "job-b");

        second.complete();
        drop(second);
        let snapshot = registry.snapshot();
        assert_eq!(snapshot["state"], "releasing");
        assert_eq!(snapshot["loadedArtifacts"], 0);
        assert_eq!(snapshot["releasingArtifacts"], 1);
        assert_eq!(snapshot["activeReferences"], 0);
        assert_eq!(snapshot["releases"].as_array().unwrap().len(), 1);
        assert_eq!(snapshot["releases"][0]["reason"], "released");

        thread::sleep(std::time::Duration::from_millis(80));
        let snapshot = registry.snapshot();
        assert_eq!(snapshot["residentArtifacts"], 0);
        assert_eq!(snapshot["residentModuleBytes"], 0);
        assert_eq!(snapshot["state"], "idle");
        assert!(
            snapshot["events"]
                .as_array()
                .unwrap()
                .iter()
                .any(|event| event["event"] == "plugin_unloaded")
        );
    }

    #[test]
    fn failed_load_cleans_up_immediately_and_records_no_resident_artifact() {
        let registry = make_registry(RuntimeLimits::default());
        let artifact = make_artifact("org.flowra.example.bad", "0.1.0", &"b".repeat(64));
        let load = registry.begin(
            &artifact,
            "wasm",
            "job-fail",
            None,
            "transform",
            &[],
            Some(b"not wasm"),
        );
        // Compilation failure never creates an entry or a reference.
        assert!(matches!(load, Err(ref error) if error.code == "invalid_artifact"));
        let snapshot = registry.snapshot();
        assert_eq!(snapshot["residentArtifacts"], 0);
        assert_eq!(snapshot["activeReferences"], 0);
        assert_eq!(snapshot["counters"]["totalFailures"], 1);
        assert!(
            snapshot["events"]
                .as_array()
                .unwrap()
                .iter()
                .any(|event| event["event"] == "load_failed")
        );

        // A runtime failure after a successful load removes the entry at once.
        let good = make_artifact("org.flowra.example.normalize", "0.1.0", &"c".repeat(64));
        let wasm = normalize();
        let mut load = registry
            .begin(
                &good,
                "wasm",
                "job-fail-2",
                None,
                "transform",
                &[],
                Some(&wasm),
            )
            .unwrap();
        load.fail("plugin_trap");
        drop(load);
        let snapshot = registry.snapshot();
        assert_eq!(snapshot["residentArtifacts"], 0);
        assert_eq!(snapshot["activeReferences"], 0);
        assert_eq!(snapshot["releases"][0]["reason"], "failed");
        assert_eq!(snapshot["releases"][0]["error"], "plugin_trap");
    }

    #[test]
    fn cache_capacity_is_enforced_without_evicting_active_code() {
        let registry = make_registry(RuntimeLimits {
            max_artifacts: 1,
            ..Default::default()
        });
        let wasm = normalize();
        let first = make_artifact("org.flowra.example.normalize", "0.1.0", &"d".repeat(64));
        let second = make_artifact("org.flowra.example.normalize", "0.2.0", &"e".repeat(64));
        let mut a = registry
            .begin(&first, "wasm", "job-a", None, "transform", &[], Some(&wasm))
            .unwrap();
        let blocked = registry.begin(
            &second,
            "wasm",
            "job-b",
            None,
            "transform",
            &[],
            Some(&wasm),
        );
        assert!(
            matches!(blocked, Err(ref error) if error.code == "runtime_cache_capacity_exceeded")
        );
        assert_eq!(registry.snapshot()["activeReferences"], 1);
        assert_eq!(registry.snapshot()["artifacts"][0]["id"], first.id);
        a.complete();
        drop(a);
        // The released entry is still in its grace window, but a new active
        // load may evict it to make room. No active code is ever evicted.
        let mut b = registry
            .begin(
                &second,
                "wasm",
                "job-b",
                None,
                "transform",
                &[],
                Some(&wasm),
            )
            .unwrap();
        let snapshot = registry.snapshot();
        assert_eq!(snapshot["artifacts"][0]["id"], second.id);
        assert_eq!(snapshot["counters"]["totalCacheEvictions"], 1);
        b.complete();
        drop(b);
        // Module-byte cap is independent of the artifact-count cap.
        let tiny = make_registry(RuntimeLimits {
            max_module_bytes: 8,
            ..Default::default()
        });
        let blocked = tiny.begin(
            &first,
            "wasm",
            "job-bytes",
            None,
            "transform",
            &[],
            Some(&wasm),
        );
        assert!(
            matches!(blocked, Err(ref error) if error.code == "runtime_cache_capacity_exceeded")
        );
        assert!(tiny.snapshot()["artifacts"].as_array().unwrap().is_empty());
    }

    #[test]
    fn native_process_records_pid_rss_and_release_without_sharing_task_state() {
        let registry = make_registry(RuntimeLimits::default());
        let artifact = make_artifact("org.flowra.test.native", "0.1.0", &"f".repeat(64));
        let mut a = registry
            .begin(
                &artifact,
                "native",
                "job-a",
                None,
                "discover",
                &["rust-source-v1".into()],
                None,
            )
            .unwrap();
        let instance = a.process_started(4242, "job-object").unwrap();
        a.instance_progress(instance, Some(4096), Some(1));
        let snapshot = registry.snapshot();
        assert_eq!(snapshot["activeProcesses"], 1);
        assert_eq!(snapshot["processes"][0]["pid"], 4242);
        assert_eq!(snapshot["processes"][0]["rssBytes"], 4096);
        assert_eq!(snapshot["processes"][0]["jobId"], "job-a");
        assert_eq!(snapshot["modules"].as_array().unwrap().len(), 0);

        // A second parallel task gets an independent process entry.
        let mut b = registry
            .begin(
                &artifact,
                "native",
                "job-b",
                None,
                "discover",
                &["rust-source-v1".into()],
                None,
            )
            .unwrap();
        let other = b.process_started(4243, "job-object").unwrap();
        assert_ne!(instance, other);
        assert_eq!(registry.snapshot()["activeProcesses"], 2);
        a.finish_instance(instance, Some(8192), Some(3), "exited");
        a.complete();
        drop(a);
        let snapshot = registry.snapshot();
        assert_eq!(snapshot["activeProcesses"], 1);
        assert_eq!(snapshot["processes"][0]["pid"], 4243);
        assert_eq!(snapshot["activeReferences"], 1);
        b.finish_instance(other, Some(2048), Some(1), "exited");
        b.complete();
        drop(b);
        assert_eq!(registry.snapshot()["activeProcesses"], 0);
        assert_eq!(registry.snapshot()["activeReferences"], 0);
        assert_eq!(registry.snapshot()["releases"][0]["processes"], 0);
    }

    #[test]
    fn reset_drops_all_resident_code_and_is_idempotent_with_late_guards() {
        let registry = make_registry(RuntimeLimits::default());
        let wasm = normalize();
        let artifact = make_artifact("org.flowra.example.normalize", "0.1.0", &"1".repeat(64));
        let mut load = registry
            .begin(
                &artifact,
                "wasm",
                "job-a",
                None,
                "transform",
                &[],
                Some(&wasm),
            )
            .unwrap();
        // Simulate a fresh session: reset without a successful release.
        registry.reset("session_reset");
        let snapshot = registry.snapshot();
        assert_eq!(snapshot["residentArtifacts"], 0);
        assert_eq!(snapshot["activeReferences"], 0);
        assert_eq!(snapshot["counters"]["resets"], 1);
        assert!(
            snapshot["events"]
                .as_array()
                .unwrap()
                .iter()
                .any(|event| event["event"] == "runtime_reset")
        );
        // The old guard dropping later must not recreate or panic.
        load.complete();
        drop(load);
        assert_eq!(registry.snapshot()["residentArtifacts"], 0);
    }
}
