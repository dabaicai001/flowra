//! Per-allocation native execution. Worker authorization is independent
//! of catalog installation and is re-read at registration and every start.
use super::runtime_registry::RuntimeLoad;
use super::{Execution, PluginError, PluginKind, PluginRecord};
use flowra_native_runtime::{DiskLimit, NativeLimits, NativeSession};
use flowra_plugin_sdk::Request;
use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{fs, io::Read, path::Path};
use tokio::sync::oneshot;

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Disk {
    major: u32,
    minor: u32,
    bytes_per_second: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(super) struct Grant {
    artifact: super::PluginArtifact,
    permission: String,
    platform: String,
    disk: Option<Disk>,
    #[serde(skip)]
    approval: Option<Approval>,
    // Only the host can attach transfer configuration, never a policy file.
    #[serde(skip)]
    pub(super) transfer: Option<(std::path::PathBuf, flowra_security::Mode)>,
}

// The deployment authority pins both the publisher and the exact approved
// signed document, so an older signed grant cannot be replayed by the catalog.
#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct SignedPolicy {
    format: String,
    dependency_lock_sha256: String,
    grants: Vec<Grant>,
}

struct Approval {
    path: std::path::PathBuf,
    pin: [u8; 64],
}

fn bounded(path: &Path, limit: u64) -> Result<Vec<u8>, PluginError> {
    if !fs::symlink_metadata(path).is_ok_and(|m| m.is_file() && m.len() <= limit) {
        return Err(denied());
    }
    let mut buf = Vec::new();
    fs::File::open(path)
        .and_then(|f| f.take(limit + 1).read_to_end(&mut buf))
        .map_err(|_| denied())?;
    if buf.len() as u64 > limit {
        return Err(denied());
    }
    Ok(buf)
}

impl Approval {
    fn verify(path: &Path, bytes: &[u8]) -> Result<(Self, Vec<Grant>), PluginError> {
        let pin: [u8; 64] = bounded(&path.with_added_extension("trust"), 64)?
            .try_into()
            .map_err(|_| denied())?;
        if pin[32..] != Sha256::digest(bytes)[..] {
            return Err(denied());
        }
        let signature = bounded(&path.with_added_extension("sig"), 64)?;
        ring::signature::UnparsedPublicKey::new(&ring::signature::ED25519, &pin[..32])
            .verify(bytes, &signature)
            .map_err(|_| denied())?;
        let policy: SignedPolicy = serde_json::from_slice(bytes).map_err(|_| denied())?;
        if policy.format != "flowra.native.v1"
            || policy.dependency_lock_sha256.len() != 64
            || !policy
                .dependency_lock_sha256
                .bytes()
                .all(|c| c.is_ascii_hexdigit())
        {
            return Err(denied());
        }
        Ok((
            Self {
                path: path.to_owned(),
                pin,
            },
            policy.grants,
        ))
    }

    fn check(&self) -> Result<(), PluginError> {
        let current = bounded(&self.path, 65536).and_then(|bytes| Self::verify(&self.path, &bytes));
        if current.is_ok_and(|(approval, _)| approval.pin == self.pin) {
            Ok(())
        } else {
            Err(PluginError::new("native_authorization_revoked"))
        }
    }
}

async fn revoked(approval: Option<&Approval>) -> PluginError {
    let Some(approval) = approval else {
        return std::future::pending().await;
    };
    loop {
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        if let Err(error) = approval.check() {
            return error;
        }
    }
}

impl Grant {
    fn disk_limit(&self) -> Option<DiskLimit> {
        self.disk.as_ref().map(|d| DiskLimit {
            major: d.major,
            minor: d.minor,
            bytes_per_second: d.bytes_per_second,
        })
    }
    pub(super) fn probe(&self) -> Result<(), PluginError> {
        NativeLimits {
            disk: self.disk_limit(),
            ..Default::default()
        }
        .check_isolation()
    }
}

pub(super) fn validate_read(operation: &str, input: &Value) -> Result<(), PluginError> {
    if operation == "read" && input.get("pageSize").is_some() {
        for field in ["pageSize", "limit"] {
            if !input[field]
                .as_u64()
                .is_some_and(|n| (1..=100).contains(&n))
            {
                return Err(PluginError::at("invalid_input", format!("/input/{field}")));
            }
        }
    }
    Ok(())
}

fn denied() -> PluginError {
    PluginError::new("native_not_authorized")
}

pub(super) fn authorize(
    path: Option<&Path>,
    record: &PluginRecord,
    production: bool,
) -> Result<Grant, PluginError> {
    let path = path.ok_or_else(denied)?;
    let buf = bounded(path, 65536)?;
    let (approval, grants) = if production {
        let (approval, grants) = Approval::verify(path, &buf)?;
        (Some(approval), grants)
    } else {
        (None, serde_json::from_slice(&buf).map_err(|_| denied())?)
    };
    let platform = format!("{}-{}", std::env::consts::OS, std::env::consts::ARCH);
    let mut matching = grants.into_iter().filter(|g| {
        g.artifact == record.artifact
            && g.platform == platform
            && record.manifest.permissions.as_slice() == [g.permission.as_str()]
    });
    let mut grant = matching.next().ok_or_else(denied)?;
    grant.approval = approval;
    if matching.next().is_some() {
        return Err(denied());
    }
    if production && grant.disk.is_none() {
        return Err(PluginError::new("disk_quota_required"));
    }
    if grant
        .disk
        .as_ref()
        .is_some_and(|d| !cfg!(target_os = "linux") || d.bytes_per_second == 0)
    {
        return Err(PluginError::new("isolation_unavailable"));
    }
    Ok(grant)
}

// Never reopen the shared catalog path after digest validation. An isolated,
// ephemeral executable copy is scoped to this allocation only.
struct Program(tempfile::TempDir);

#[cfg(windows)]
impl Drop for Program {
    fn drop(&mut self) {
        // A cancelled future drops its job before the child image is
        // unmapped. Retry the private copy only, never the catalog file.
        let path = self.0.path().join("connector.exe");
        for _ in 0..50 {
            match fs::remove_file(&path) {
                Err(error) if matches!(error.raw_os_error(), Some(5 | 32)) => {
                    std::thread::sleep(std::time::Duration::from_millis(2));
                }
                _ => break,
            }
        }
    }
}

fn executable(bytes: Vec<u8>) -> Result<Program, PluginError> {
    let dir = tempfile::Builder::new()
        .prefix("flowra-native-")
        .tempdir()
        .map_err(|_| PluginError::new("native_staging_failed"))?;
    let path = dir.path().join("connector.exe");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700))
            .map_err(|_| PluginError::new("native_staging_failed"))?;
    }
    fs::write(&path, bytes).map_err(|_| PluginError::new("native_staging_failed"))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o500))
            .map_err(|_| PluginError::new("native_staging_failed"))?;
    }
    Ok(Program(dir))
}

fn mapped(error: PluginError, kind: PluginKind) -> PluginError {
    let code = match error.code.as_str() {
        "native_timeout" => match kind {
            PluginKind::Sink => "sink_timeout",
            _ => "source_timeout",
        },
        "native_process_failed" => match kind {
            PluginKind::Sink => "sink_process_failed",
            _ => "source_process_failed",
        },
        other => other,
    };
    if code == error.code {
        error
    } else {
        PluginError::new(code)
    }
}

// One bounded read may span several native pages. Keep all frames in
// the same allocation and never return a partial result after an error.
async fn run(
    session: &mut NativeSession,
    kind: PluginKind,
    request: Request,
) -> Result<Value, PluginError> {
    let Request {
        operation,
        config,
        mut input,
        ..
    } = request;
    if kind != PluginKind::Source || operation != "read" || input.get("pageSize").is_none() {
        let value = session.call(&operation, config, input).await?;
        super::runtime::validate_result(kind, &operation, &value)?;
        return Ok(value);
    }
    let page = input["pageSize"]
        .as_u64()
        .filter(|n| (1..=100).contains(n))
        .ok_or_else(|| PluginError::at("invalid_input", "/input/pageSize"))?;
    let total = input["limit"]
        .as_u64()
        .filter(|n| (1..=100).contains(n))
        .ok_or_else(|| PluginError::at("invalid_input", "/input/limit"))?;
    input
        .as_object_mut()
        .expect("pageSize requires object")
        .remove("pageSize");
    let mut records = Vec::new();
    let mut size = 0;
    let mut cursors = std::collections::BTreeSet::new();
    loop {
        let limit = page.min(total - records.len() as u64);
        input["limit"] = Value::from(limit);
        let mut value = session.call("read", config.clone(), input.clone()).await?;
        super::runtime::validate_result(kind, "read", &value)?;
        let batch = value["records"]
            .as_array_mut()
            .ok_or_else(|| PluginError::new("invalid_response"))?;
        if batch.len() as u64 > limit {
            return Err(PluginError::new("invalid_response"));
        }
        let count = batch.len();
        size += serde_json::to_vec(&batch)
            .map_err(|_| PluginError::new("invalid_response"))?
            .len();
        if size > super::process::MAX_REPLY {
            return Err(PluginError::new("response_too_large"));
        }
        records.append(batch);
        if value["done"] == true || records.len() as u64 == total {
            value["records"] = Value::Array(records);
            return Ok(value);
        }
        let next = &value["next"];
        if count == 0
            || next.is_null()
            || input["offset"] == *next
            || !cursors.insert(next.to_string())
        {
            return Err(PluginError::new("invalid_response"));
        }
        input["offset"] = next.clone();
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn start(
    bytes: Vec<u8>,
    record: PluginRecord,
    request: Request,
    mut limits: NativeLimits,
    grant: Grant,
    assignment: Option<(crate::dispatch::PluginFence, crate::dispatch::UnitResources)>,
    shared: Option<std::sync::Arc<crate::storage::SharedBackend>>,
    mut load: RuntimeLoad,
) -> Result<Execution, PluginError> {
    let kind = record.kind();
    limits.disk = grant.disk_limit();
    let (tx, rx) = oneshot::channel();
    let task = tokio::spawn(async move {
        let mut instance_id: Option<u64> = None;
        let mut process_metrics: Option<(Option<u64>, u64)> = None;
        let lease = assignment.as_ref().map(|(f, _)| f.deadline.clone());
        let execute = async {
            let dir = tokio::task::spawn_blocking(move || executable(bytes))
                .await
                .map_err(|_| PluginError::new("native_staging_failed"))??;
            // Pass only host-configured non-secret file references. The
            // connector opens the encrypted vault itself; credential values
            // never enter the job config, control plane or native frames.
            let mut environment: Vec<(String, std::ffi::OsString)> = [
                "FLOWRA_NATIVE_PROFILES",
                "FLOWRA_VAULT",
                "FLOWRA_VAULT_KEY_FILE",
            ]
            .into_iter()
            .filter_map(|name| std::env::var_os(name).map(|value| (name.to_owned(), value)))
            .collect();
            // Both the submitted configuration and the native response must
            // opt in. Never repeat a sink or a managed checkpoint operation.
            let continuous = kind == PluginKind::Source
                && request.operation == "snapshot"
                && request.config["session_mode"] == "continuous-v1";
            if continuous {
                if request.input.get("rangePlan").is_some()
                    || assignment.as_ref().is_none_or(|(f, _)| f.sync_id.is_some())
                {
                    return Err(PluginError::new("continuous_assignment_required"));
                }
                environment.push(("FLOWRA_NATIVE_RENEWAL".to_owned(), "1".into()));
            }
            if let Some((fence, amount)) = &assignment {
                let context = tokio::time::timeout(
                    limits.timeout,
                    fence.verify(shared.as_deref(), *amount, &record.form),
                )
                .await
                .map_err(|_| PluginError::new("assignment_unavailable"))??;
                if fence.sync_id.is_some()
                    && let Some((path, mode)) = &grant.transfer
                {
                    environment
                        .push(("FLOWRA_TRANSFER_CONFIG".to_owned(), path.as_os_str().into()));
                    environment.push(("FLOWRA_TRANSFER_MODE".to_owned(), mode.as_str().into()));
                }
                if let Some(id) = &fence.sync_id
                    && fence.run.operation == "snapshot"
                {
                    let encoded = shared
                        .as_ref()
                        .ok_or_else(|| PluginError::new("shared_storage_required"))?
                        .stage_context(id, &fence.job_id)
                        .await
                        .map_err(|_| PluginError::new("stale_sync_assignment"))?;
                    environment.push(("FLOWRA_SYNC_STAGE".to_owned(), encoded.into()));
                }
                if let Some(context) = context {
                    let encoded = serde_json::to_string(&context)
                        .map_err(|_| PluginError::new("invalid_sync_fence"))?;
                    environment.push(("FLOWRA_NATIVE_SYNC_FENCE".to_owned(), encoded.into()));
                }
            }
            if let Some(approval) = &grant.approval {
                approval.check()?;
                eprintln!(
                    "{}",
                    serde_json::json!({"event":"native_authorized","artifact":record.artifact})
                );
            }
            let mut session = NativeSession::spawn_with_env(
                &dir.0.path().join("connector.exe"),
                limits,
                &environment,
            )
            .await?;
            instance_id = load.process_started(
                session.pid().unwrap_or_default(),
                session.isolation_kind().as_str(),
            );
            if assignment
                .as_ref()
                .is_some_and(|(fence, _)| tokio::time::Instant::now() >= *fence.deadline.borrow())
            {
                return Err(PluginError::new("assignment_expired"));
            }
            let result = if !continuous {
                tokio::time::timeout(limits.timeout, run(&mut session, kind, request))
                    .await
                    .unwrap_or_else(|_| Err(PluginError::new("native_timeout")))
            } else {
                let mut rounds = 0u64;
                loop {
                    let started = tokio::time::Instant::now();
                    let call = tokio::time::timeout(
                        limits.timeout,
                        run(&mut session, kind, request.clone()),
                    )
                    .await
                    .unwrap_or_else(|_| Err(PluginError::new("native_timeout")));
                    let mut reply = match call {
                        Ok(reply) => reply,
                        Err(error) => break Err(error),
                    };
                    rounds = rounds.saturating_add(1);
                    match reply.get("renewSession").and_then(Value::as_bool) {
                        Some(false) => {
                            reply["sessionRounds"] = Value::from(rounds);
                            break Ok(reply);
                        }
                        Some(true) => {}
                        None => break Err(PluginError::new("invalid_renewal")),
                    }
                    // No tight loop even if a trusted source returns early.
                    tokio::time::sleep_until(started + std::time::Duration::from_secs(1)).await;
                    let (fence, amount) = assignment
                        .as_ref()
                        .ok_or_else(|| PluginError::new("continuous_assignment_required"))?;
                    tokio::time::timeout(
                        limits.timeout,
                        fence.verify(shared.as_deref(), *amount, &record.form),
                    )
                    .await
                    .map_err(|_| PluginError::new("assignment_unavailable"))??;
                    if let Some(approval) = &grant.approval {
                        approval.check()?;
                    }
                    if tokio::time::Instant::now() >= *fence.deadline.borrow() {
                        break Err(PluginError::new("assignment_expired"));
                    }
                }
            };
            process_metrics = Some((session.peak_memory_bytes(), session.calls()));
            if let Some(instance) = instance_id {
                load.instance_progress(
                    instance,
                    process_metrics.and_then(|(rss, _)| rss),
                    process_metrics.map(|(_, calls)| calls),
                );
            }
            session.shutdown().await;
            result
        };
        let guarded = async {
            tokio::select! {
                biased;
                error = revoked(grant.approval.as_ref()) => Err(error),
                result = execute => result,
            }
        };
        let outcome = if let Some(deadline) = lease {
            tokio::select! {
                biased;
                _ = crate::dispatch::lease_expired(deadline) => Err(PluginError::new("assignment_expired")),
                result = guarded => result,
            }
        } else {
            guarded.await
        };
        if let Some(instance) = instance_id {
            let (rss, calls) = process_metrics.unwrap_or((None, 0));
            load.finish_instance(
                instance,
                rss,
                Some(calls),
                if outcome.is_ok() { "exited" } else { "failed" },
            );
        }
        match &outcome {
            Ok(_) => load.complete(),
            Err(error) => load.fail(&error.code),
        }
        drop(load);
        if outcome
            .as_ref()
            .is_err_and(|e| e.code == "native_authorization_revoked")
        {
            eprintln!(
                "{}",
                serde_json::json!({"event":"native_authorization_revoked","artifact":record.artifact})
            );
        }
        let reply = outcome.map_err(|error| mapped(error, kind));
        let reply = if serde_json::to_vec(&reply)
            .is_ok_and(|bytes| bytes.len() <= super::process::MAX_REPLY)
        {
            reply
        } else {
            Err(PluginError::new("response_too_large"))
        };
        let _ = tx.send(reply);
    });
    Ok(Execution::Pending(task, rx))
}

#[cfg(test)]
mod approval_tests {
    use super::*;
    use ring::signature::{Ed25519KeyPair, KeyPair};

    #[tokio::test]
    async fn running_grant_is_revoked_when_trust_is_removed() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("policy.json");
        let bytes = serde_json::to_vec(&serde_json::json!({
            "format":"flowra.native.v1","dependencyLockSha256":"1".repeat(64),"grants":[]
        }))
        .unwrap();
        let key = Ed25519KeyPair::from_seed_unchecked(&[7; 32]).unwrap();
        let pin = path.with_added_extension("trust");
        fs::write(&path, &bytes).unwrap();
        fs::write(path.with_added_extension("sig"), key.sign(&bytes).as_ref()).unwrap();
        fs::write(
            &pin,
            [key.public_key().as_ref(), &Sha256::digest(&bytes)].concat(),
        )
        .unwrap();
        let (approval, _) = Approval::verify(&path, &bytes).unwrap();
        approval.check().unwrap();
        fs::remove_file(pin).unwrap();
        let error =
            tokio::time::timeout(std::time::Duration::from_secs(3), revoked(Some(&approval)))
                .await
                .unwrap();
        assert_eq!(error.code, "native_authorization_revoked");
    }
}
