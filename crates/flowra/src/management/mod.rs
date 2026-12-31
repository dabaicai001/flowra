//! Local management API for the AI/JSON CLI (F05a).
//!
//! Each Coordinator and Worker may expose a loopback-only, token-authenticated
//! API. The API is a thin, permission-checked adapter over the same `Runtime`
//! command path used by the development console. It adds capability
//! discovery, generic resources, idempotent invoke, confirmations, operation
//! records and a persistent audit stream.

mod catalog;
mod connections;
mod controller;
mod maintenance;
mod observe;
mod plugin_catalog;
mod plugin_import;
mod server;
mod settings;
mod store;
mod sync;
mod trace;
mod workbench;

pub(crate) use server::Handle;
pub(crate) use settings::Settings;
use store::Store;
pub(crate) use sync::verify_sync_order;

pub(crate) fn start(
    runtime: std::sync::Arc<crate::runtime::Runtime>,
    settings: Settings,
    base: &std::path::Path,
    node_id: &str,
    role: crate::Role,
    mode: flowra_security::Mode,
    shared: Option<std::sync::Arc<crate::storage::SharedBackend>>,
) -> Result<Handle, String> {
    server::start(runtime, settings, base, node_id, role, mode, shared)
}

/// Open one Store connection for the controller or an API worker. Shared
/// backends hand each caller the same durable backend without sharing a
/// connection lock; local SQLite uses WAL so independent connections can
/// commit short transactions without holding a process-wide mutex across
/// request or network waits.
pub(crate) fn open_store(
    settings: &Settings,
    base: &std::path::Path,
    role: crate::Role,
    shared: Option<std::sync::Arc<crate::storage::SharedBackend>>,
) -> Result<Store, String> {
    if let Some(shared) = shared {
        let checkpoint_cache =
            (role == crate::Role::Coordinator).then(|| base.join("checkpoint-cache"));
        Store::open_shared(shared, checkpoint_cache.as_deref()).map_err(str::to_owned)
    } else {
        let store_path = base.join(&settings.store);
        let checkpoint_dir =
            (role == crate::Role::Coordinator).then(|| base.join(&settings.checkpoint_dir));
        Store::open_with_checkpoints(&store_path, checkpoint_dir.as_deref()).map_err(str::to_owned)
    }
}

#[cfg(test)]
mod tests {
    use super::catalog::*;
    use super::catalog::{OPERATIONS, RESOURCES, operation, resource};
    use serde::Deserialize;
    use std::collections::BTreeSet;

    #[derive(Clone, Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Coverage {
        api_version: String,
        scope: Vec<String>,
        readables: Vec<CoverageEntry>,
        actions: Vec<CoverageEntry>,
    }

    #[derive(Clone, Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct CoverageEntry {
        id: String,
        tasks: Vec<String>,
        surface: String,
        #[serde(default)]
        resource_type: Option<String>,
        #[serde(default)]
        operation: Option<String>,
        #[serde(default)]
        fields: Vec<String>,
        #[serde(default)]
        evidence: Option<String>,
        #[serde(default)]
        mutating: Option<bool>,
        #[serde(default)]
        confirmation: Option<bool>,
        test: String,
    }

    fn validate_coverage(coverage: &Coverage) -> Result<(), String> {
        let expected: BTreeSet<&str> = [
            "F01", "F02", "F03", "F03a", "F03b", "F04", "F05", "F05a", "F06", "F06a", "F08", "F09",
            "F10", "F11", "F12", "F13", "P01a", "P03", "P06a", "P06b", "P06c", "P06d", "P10",
            "P11", "F17", "F19", "F21", "UI-02a", "UI-02b", "UI-02c", "UI-02d", "UI-02e", "K01",
            "K02", "T04", "T05", "T06", "T07", "T08", "T10", "T11", "T12",
        ]
        .into_iter()
        .collect();
        if coverage.api_version != API_VERSION {
            return Err("coverage apiVersion does not match the catalog".into());
        }
        if coverage
            .scope
            .iter()
            .map(String::as_str)
            .collect::<BTreeSet<_>>()
            != expected
        {
            return Err(
                "coverage scope must name exactly F01..F06a, F08 through F13, P01a, P03, P06a..P06d, P10, P11, F17, F19, F21, UI-02a..e, K01..K02, T04..T08, T10, T11 and T12"
                    .into(),
            );
        }
        let mut readable_ids = BTreeSet::new();
        let mut action_ids = BTreeSet::new();
        for entry in &coverage.readables {
            if !readable_ids.insert(entry.id.as_str()) {
                return Err(format!("duplicate readable id {}", entry.id));
            }
        }
        for entry in &coverage.actions {
            if !action_ids.insert(entry.id.as_str()) {
                return Err(format!("duplicate action id {}", entry.id));
            }
        }
        for entry in coverage.readables.iter().chain(&coverage.actions) {
            if entry.tasks.is_empty()
                || entry
                    .tasks
                    .iter()
                    .any(|task| !expected.contains(task.as_str()))
            {
                return Err(format!("coverage {} has an invalid task list", entry.id));
            }
            if entry.surface.trim().is_empty() || entry.test.trim().is_empty() {
                return Err(format!("coverage {} lacks a surface or test", entry.id));
            }
            if let Some(resource_type) = &entry.resource_type
                && resource(resource_type).is_none()
            {
                return Err(format!(
                    "coverage {} names unknown resource {resource_type}",
                    entry.id
                ));
            }
        }
        for entry in &coverage.readables {
            if entry.fields.is_empty() {
                return Err(format!("readable {} has no fields", entry.id));
            }
            if entry.resource_type.is_none() && entry.evidence.as_deref().is_none_or(str::is_empty)
            {
                return Err(format!(
                    "readable {} must name a resource or evidence",
                    entry.id
                ));
            }
            if let Some(resource_type) = &entry.resource_type {
                let spec = resource(resource_type)
                    .ok_or_else(|| format!("readable {} names unknown resource", entry.id))?;
                let schema = (spec.schema)();
                let properties = schema["properties"]
                    .as_object()
                    .ok_or_else(|| format!("resource {resource_type} has no property schema"))?;
                for field in &entry.fields {
                    let root = field.split(['.', '[']).next().unwrap_or(field);
                    if !properties.contains_key(root) {
                        return Err(format!(
                            "readable {} field {field} is absent from the {resource_type} schema",
                            entry.id
                        ));
                    }
                }
            }
            if let Some(operation_id) = &entry.operation {
                let spec = operation(operation_id)
                    .ok_or_else(|| format!("readable {} names unknown operation", entry.id))?;
                let schema = (spec.output)();
                let properties = schema["properties"]
                    .as_object()
                    .ok_or_else(|| format!("operation {operation_id} has no output schema"))?;
                for field in &entry.fields {
                    let root = field.split(['.', '[']).next().unwrap_or(field);
                    if !properties.contains_key(root) {
                        return Err(format!(
                            "readable {} field {field} is absent from the {operation_id} output schema",
                            entry.id
                        ));
                    }
                }
            }
        }
        for entry in &coverage.actions {
            if entry.mutating.is_none() || entry.confirmation.is_none() {
                return Err(format!(
                    "action {} must declare mutating and confirmation",
                    entry.id
                ));
            }
            if let Some(operation_id) = &entry.operation {
                let spec = operation(operation_id)
                    .ok_or_else(|| format!("action {} names unknown operation", entry.id))?;
                if entry.mutating != Some(spec.mutating)
                    || entry.confirmation != Some(spec.confirmation_required)
                {
                    return Err(format!(
                        "action {} flags disagree with operation {}",
                        entry.id, operation_id
                    ));
                }
            }
        }
        for kind in RESOURCES.iter().map(|resource| resource.kind) {
            if !coverage
                .readables
                .iter()
                .any(|entry| entry.resource_type.as_deref() == Some(kind))
            {
                return Err(format!("catalog resource {kind} has no readable mapping"));
            }
        }
        for spec in OPERATIONS {
            if !coverage
                .actions
                .iter()
                .any(|entry| entry.operation.as_deref() == Some(spec.id))
            {
                return Err(format!(
                    "catalog operation {} has no action mapping",
                    spec.id
                ));
            }
        }
        for task in &expected {
            if !coverage
                .readables
                .iter()
                .any(|entry| entry.tasks.iter().any(|value| value == task))
            {
                return Err(format!("task {task} has no readable mapping"));
            }
            if !coverage
                .actions
                .iter()
                .any(|entry| entry.tasks.iter().any(|value| value == task))
            {
                return Err(format!("task {task} has no action mapping"));
            }
        }
        Ok(())
    }

    #[test]
    fn every_catalog_entry_has_unique_identity_and_schema() {
        let mut resource_kinds = std::collections::BTreeSet::new();
        for spec in RESOURCES {
            assert!(resource_kinds.insert(spec.kind));
            let schema = (spec.schema)();
            assert_eq!(schema["type"], "object");
            for filter in spec.filters {
                assert!(!filter.is_empty());
            }
        }
        let mut ids = std::collections::BTreeSet::new();
        for spec in OPERATIONS {
            assert!(ids.insert(spec.id));
            assert_eq!((spec.input)()["type"], "object");
            assert_eq!((spec.output)()["type"], "object");
            assert!(!spec.title.is_empty());
            assert!(!spec.description.is_empty());
            if spec.confirmation_required {
                assert!(spec.mutating);
            }
        }
    }

    #[test]
    fn coverage_manifest_matches_catalog_both_ways_and_deletion_fails() {
        let coverage: Coverage =
            serde_json::from_str(include_str!("../../../../docs/ai-coverage.json")).unwrap();
        validate_coverage(&coverage).unwrap();
        assert_eq!(RESOURCES.len(), 16);
        assert_eq!(OPERATIONS.len(), 56);
        assert!(coverage.readables.len() >= 103);
        assert!(coverage.actions.len() >= 76);

        let mut missing_readable = coverage.clone();
        missing_readable
            .readables
            .retain(|entry| entry.resource_type.as_deref() != Some("node"));
        assert!(validate_coverage(&missing_readable).is_err());
        let mut missing_action = coverage.clone();
        missing_action
            .actions
            .retain(|entry| entry.operation.as_deref() != Some("plugins.install"));
        assert!(validate_coverage(&missing_action).is_err());
        let mut wrong_flags = coverage.clone();
        wrong_flags.actions[0].mutating = Some(!wrong_flags.actions[0].mutating.unwrap());
        assert!(validate_coverage(&wrong_flags).is_err());
    }
}
