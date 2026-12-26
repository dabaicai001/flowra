//! Wildcard discovery is read-only. Appending a table never reindexes an
//! existing member or reuses an existing target's ownership.
use super::*;

pub(super) fn catalog(check: &CheckState, automatic: bool) -> Result<Vec<String>, &'static str> {
    let result = check.result.as_ref().ok_or("group_invalid_catalog")?;
    let items = result["tables"].as_array().ok_or("group_invalid_catalog")?;
    if items.len() > MAX_GROUP_TABLES
        || (!result["next"].is_null() && items.len() == MAX_GROUP_TABLES)
    {
        return Err("group_too_many_tables");
    }
    if !result["next"].is_null() {
        return Err("group_discovery_incomplete");
    }
    if automatic && result["groupVersion"] != 1 {
        return Err("group_discovery_unsupported");
    }
    let mut names = BTreeSet::new();
    for item in items {
        let name = item.as_str().ok_or("group_invalid_catalog")?;
        if is_ledger_table_name(name) {
            continue;
        }
        if !valid_identifier_name(name) {
            if automatic || result["groupVersion"] == 1 {
                return Err("group_invalid_table_name");
            }
            continue;
        }
        names.insert(name.to_owned());
    }
    if names.is_empty() {
        return Err("group_no_tables");
    }
    Ok(names.into_iter().collect())
}

pub(super) fn reject(record: &mut SyncRecord, code: &str, now: u64) {
    if let Some(check) = record.checks.source.as_mut() {
        check.state = CheckStatus::Error;
        check.checked_at_ms = Some(now);
        check.error = Some(CheckError {
            code: code.into(),
            path: Some("/tables".into()),
            message: Some(
                match code {
                    "group_too_many_tables" => "整库超过 32 张表，请分组显式选表。",
                    "group_no_tables" => "没有可同步的基础表。",
                    "sync_child_id_conflict" => "成员 ID 已被占用，请检查已有任务。",
                    "group_discovery_incomplete" | "group_discovery_unsupported" => {
                        "源插件未返回完整目录，请升级插件或显式选表。"
                    }
                    _ => "整库目录无效，请检查表名并重新测试。",
                }
                .into(),
            ),
        });
    }
    record.updated_at_ms = now;
    record.checks.tables_cache = None;
    record.history_push(now, "discovery_failed", Some(code.into()), None);
}

fn stop(store: &Store, parent: &mut SyncRecord, code: &str, now: u64) -> Result<(), &'static str> {
    fail_record(
        parent,
        SyncError {
            code: code.into(),
            path: Some("/tables".into()),
            message: Some("自动纳表已停止。请检查目录、目标空表和成员结构后恢复。".into()),
            job_id: None,
            step: Some("discover".into()),
            at_ms: now,
        },
        now,
    );
    store_record(store, parent)
}

pub(super) fn refresh(
    runtime: &Runtime,
    store: &Store,
    parent: &mut SyncRecord,
    now: u64,
) -> Result<(), &'static str> {
    if parent.runtime.next_poll_at_ms.is_some_and(|t| t > now) {
        return Ok(());
    }
    let children = load_group_children(store, parent)?;
    if let Some(mut child) = children.into_iter().find(|c| c.status == SyncStatus::Draft) {
        if !child.require_empty {
            return stop(store, parent, "unexpected_draft", now);
        }
        if child.checks.source.is_none() {
            if let Err(error) = test_connections(runtime, store, &json!({"syncId":child.id})) {
                return stop(store, parent, &error.code, now);
            }
            return Ok(());
        }
        if [&child.checks.source, &child.checks.target]
            .iter()
            .any(|c| c.as_ref().is_some_and(|c| c.state == CheckStatus::Pending))
        {
            return Ok(());
        }
        let target = child
            .checks
            .target
            .as_ref()
            .and_then(|c| c.result.as_ref())
            .map(|r| &r["sink"]);
        if !target.is_some_and(|s| {
            s["tableExists"] == true
                && s["requireEmptyVersion"] == 1
                && s["hasExistingRows"] == false
                && s["ledger"].is_null()
        }) {
            return stop(store, parent, "new_table_requires_empty_target", now);
        }
        child.mapping.confirmed = true;
        let prepared = match prepare_start(runtime, store, &child) {
            Ok(p) if p.native => p,
            Ok(_) => return stop(store, parent, "native_group_required", now),
            Err(error) => return stop(store, parent, &error.code, now),
        };
        apply_start(&mut child, &prepared, now);
        parent.history_push(now, "table_included", child.table.clone(), None);
        parent.updated_at_ms = now;
        return store_group(store, parent, &[child]);
    }
    if parent
        .checks
        .source
        .as_ref()
        .is_some_and(|c| c.state == CheckStatus::Pending)
    {
        if !tick_checks(runtime, parent, now) {
            return Ok(());
        }
        let check = parent
            .checks
            .source
            .as_ref()
            .ok_or("group_invalid_catalog")?;
        if check.state == CheckStatus::Pending {
            return store_record(store, parent);
        }
        if check.state == CheckStatus::Error {
            return stop(store, parent, "catalog_refresh_failed", now);
        }
        let names = match catalog(check, true) {
            Ok(names) => names,
            Err(code) => return stop(store, parent, code, now),
        };
        let tables = parent.group_tables.as_mut().ok_or("sync_group_corrupt")?;
        if tables.iter().any(|name| !names.contains(name)) {
            return stop(store, parent, "group_table_removed", now);
        }
        let mut added = Vec::new();
        for name in names {
            if tables.contains(&name) {
                continue;
            }
            let id = group_child_id(&parent.id, tables.len());
            if load_record(store, &id)?.is_some() {
                return stop(store, parent, "sync_child_id_conflict", now);
            }
            let mut child = SyncRecord::new(&id, &parent.created_by, now);
            child.revision = 1;
            child.group_parent = Some(parent.id.clone());
            child.name = format!("{} · {name}", parent.name);
            child.table = Some(name.clone());
            child.source.clone_from(&parent.source);
            child.target.clone_from(&parent.target);
            child.mode = parent.mode;
            child.auto_placement = true;
            child.require_empty = true;
            child.range_shards = parent.range_shards;
            child.scheduling = parent.scheduling.clone();
            child.poll_interval_ms = parent.poll_interval_ms;
            child.history_push(now, "table_detected", Some(name.clone()), None);
            tables.push(name);
            added.push(child);
        }
        if !added.is_empty() {
            parent.revision = parent.revision.saturating_add(1);
            return store_group(store, parent, &added);
        }
        parent.runtime.next_poll_at_ms = Some(now + parent.poll_interval_ms.max(5000));
        return store_record(store, parent);
    }
    // Submit the same bounded read-only operation used for initial discovery.
    let Some(source) = parent.source.as_ref() else {
        return stop(store, parent, "missing_source", now);
    };
    let payload = RunPayload {
        operation: Some("discover".into()),
        config: source_base_config(parent, true),
        input: json!({"groupDiscovery":true}),
    };
    let Ok(run) = runtime.prepare_run(&source.plugin.id, &source.plugin.version, &payload) else {
        return stop(store, parent, "source_unavailable", now);
    };
    if source.plugin.digest.as_ref() != Some(&run.plugin.digest) {
        return stop(store, parent, "artifact_mismatch", now);
    }
    parent.checks.generation = parent.checks.generation.saturating_add(1);
    let job_id = format!("sc-{}-{}-s", parent.id, parent.checks.generation);
    if let Err(reason) = submit_run(runtime, parent, &job_id, run) {
        return stop(store, parent, &reason, now);
    }
    parent.checks.source = Some(CheckState {
        state: CheckStatus::Pending,
        job_id,
        wait_reason: None,
        checked_at_ms: None,
        result: None,
        error: None,
    });
    store_record(store, parent)
}
