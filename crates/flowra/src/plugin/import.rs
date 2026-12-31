//! T11 offline plugin import: bounded chunked staging, static preview, offline
//! dependency resolution and atomic registration.
//!
//! Nothing in this module executes plugin code, starts a process, instantiates
//! WASM, submits a job or opens a network connection. Parsing is static
//! (`Package::load_import`), trust is the existing static SDK check plus the
//! Worker-side signed native policy, and registration reuses
//! `PluginStore::install` so the shared backend stays the single commit point.

use super::manifest::{Manifest, PluginDependency};
use super::package::{MAX_ARCHIVE_BYTES, Package, sha256_hex};
use super::store::{PluginRecord, PluginStore};
use flowra_plugin_sdk::PluginError;
use flowra_store::{
    DeleteRecord, ExpectedRevision, RecordMutation, RecordOrder, RecordWrite, StoreError,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeSet, VecDeque};
use std::fs;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

/// Largest single staged chunk (hex carried inside one management frame).
pub(crate) const MAX_UPLOAD_CHUNK_BYTES: u64 = 128 * 1024;
/// Smallest chunk the protocol accepts. Small chunks let a short package be
/// resumed across several requests; they never enlarge the package limits.
pub(crate) const MIN_UPLOAD_CHUNK_BYTES: u64 = 4 * 1024;
/// Upper bound on the number of chunks per upload.
pub(crate) const MAX_UPLOAD_CHUNKS: u64 = 512;
/// Concurrent staged upload sessions.
pub(crate) const MAX_ACTIVE_UPLOADS: usize = 8;
/// Total declared bytes of all active staged uploads.
pub(crate) const MAX_STAGED_BYTES: u64 = 128 * 1024 * 1024;
/// A staged upload expires 30 minutes after it began.
pub(crate) const UPLOAD_TTL_MS: u64 = 30 * 60 * 1000;
/// Extra grace before an expired session is purged by a later request.
const UPLOAD_GRACE_MS: u64 = 60 * 1000;
const UPLOAD_SCOPE: &str = "plugin.upload";
const UPLOAD_CHUNK_SCOPE: &str = "plugin.upload.chunk";
const MAX_FILE_NAME_CHARS: usize = 128;

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

fn invalid(code: &str) -> PluginError {
    PluginError::new(code)
}

fn store_failed() -> PluginError {
    PluginError::new("upload_store_failed")
}

/// PluginError constructor that carries an optional message without forcing
/// every caller to allocate the path twice.
fn detail(code: &str, path: Option<String>, message: Option<String>) -> PluginError {
    PluginError {
        code: code.to_owned(),
        path,
        message,
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct UploadChunk {
    index: u64,
    sha256: String,
    size: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct UploadSession {
    upload_id: String,
    #[serde(default)]
    file_name: Option<String>,
    size: u64,
    chunk_size: u64,
    chunk_count: u64,
    #[serde(default)]
    declared_sha256: Option<String>,
    owner: String,
    created_at_ms: u64,
    expires_at_ms: u64,
    chunks: Vec<UploadChunk>,
    /// After a successful commit the session is kept (without chunks) as a
    /// commit marker until it expires, so concurrent/lost-response retries of
    /// the same upload return an idempotent result instead of a confusing
    /// "upload not found". Contains id/version/digest/created/restored.
    #[serde(default)]
    committed: Option<Value>,
}

pub(crate) fn valid_upload_id(id: &str) -> bool {
    id.len() == 32
        && id
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn valid_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

#[cfg(test)]
fn hex_encode(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(DIGITS[(byte >> 4) as usize] as char);
        out.push(DIGITS[(byte & 0x0f) as usize] as char);
    }
    out
}

fn hex_decode(text: &str) -> Result<Vec<u8>, PluginError> {
    if !text.len().is_multiple_of(2) {
        return Err(invalid("invalid_chunk_encoding"));
    }
    let value = |byte: u8| -> Option<u8> {
        match byte {
            b'0'..=b'9' => Some(byte - b'0'),
            b'a'..=b'f' => Some(byte - b'a' + 10),
            _ => None,
        }
    };
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.chunks(2) {
        let high = value(pair[0]).ok_or_else(|| invalid("invalid_chunk_encoding"))?;
        let low = value(pair[1]).ok_or_else(|| invalid("invalid_chunk_encoding"))?;
        out.push((high << 4) | low);
    }
    Ok(out)
}

fn chunk_key(upload_id: &str, index: u64) -> String {
    format!("{upload_id}:{index:04}")
}

fn uploads_root(store: &PluginStore) -> PathBuf {
    store.root.join("uploads")
}

fn session_path(store: &PluginStore, upload_id: &str) -> PathBuf {
    uploads_root(store).join(format!("{upload_id}.json"))
}

fn chunk_dir(store: &PluginStore, upload_id: &str) -> PathBuf {
    uploads_root(store).join(upload_id)
}

fn chunk_path(store: &PluginStore, upload_id: &str, index: u64) -> PathBuf {
    chunk_dir(store, upload_id).join(format!("{index:04}.chunk"))
}

fn session_value(session: &UploadSession) -> Result<Value, PluginError> {
    serde_json::to_value(session).map_err(|_| store_failed())
}

fn total_for_chunk(session: &UploadSession, index: u64) -> u64 {
    if index + 1 == session.chunk_count {
        session.size - session.chunk_size * (session.chunk_count - 1)
    } else {
        session.chunk_size
    }
}

fn missing_indices(session: &UploadSession) -> Vec<u64> {
    let received: BTreeSet<u64> = session.chunks.iter().map(|chunk| chunk.index).collect();
    (0..session.chunk_count)
        .filter(|index| !received.contains(index))
        .collect()
}

fn session_view(session: &UploadSession) -> Value {
    let committed = session.committed.is_some();
    let missing = if committed {
        Vec::new()
    } else {
        missing_indices(session)
    };
    json!({
        "uploadId": session.upload_id,
        "fileName": session.file_name,
        "size": session.size,
        "chunkSize": session.chunk_size,
        "chunkCount": session.chunk_count,
        "declaredSha256": session.declared_sha256,
        "receivedCount": if committed { session.chunk_count as usize } else { session.chunks.len() },
        "received": session.chunks.iter().map(|chunk| chunk.index).collect::<Vec<_>>(),
        "missing": missing,
        "complete": committed || missing.is_empty(),
        "status": if committed { "committed" } else if missing.is_empty() { "complete" } else { "uploading" },
        "committed": session.committed,
        "createdAtMs": session.created_at_ms,
        "expiresAtMs": session.expires_at_ms,
        "canResume": !committed && missing.len() < session.chunk_count as usize,
    })
}

// ---------------------------------------------------------------------------
// Staging persistence. Shared mode keeps sessions and chunks in shared
// metadata records (surviving Coordinator failover); local development mode
// keeps the same JSON under `<plugin store>/uploads/`.
// ---------------------------------------------------------------------------

fn load_session(
    store: &PluginStore,
    upload_id: &str,
) -> Result<Option<(UploadSession, u64)>, PluginError> {
    if let Some(shared) = &store.shared {
        let Some(record) = shared
            .get_record(UPLOAD_SCOPE, upload_id)
            .map_err(|_| store_failed())?
        else {
            return Ok(None);
        };
        let session: UploadSession =
            serde_json::from_value(record.value).map_err(|_| invalid("upload_state_corrupt"))?;
        if session.upload_id != upload_id {
            return Err(invalid("upload_state_corrupt"));
        }
        return Ok(Some((session, record.revision)));
    }
    let path = session_path(store, upload_id);
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(store_failed()),
    };
    let session: UploadSession =
        serde_json::from_slice(&bytes).map_err(|_| invalid("upload_state_corrupt"))?;
    if session.upload_id != upload_id {
        return Err(invalid("upload_state_corrupt"));
    }
    Ok(Some((session, 0)))
}

/// Insert a new session (expected = Missing) or replace one at `expected`.
fn write_session(
    store: &PluginStore,
    session: &UploadSession,
    expected: ExpectedRevision,
) -> Result<(), StoreError> {
    if let Some(shared) = &store.shared {
        let value = serde_json::to_value(session)
            .map_err(|_| StoreError::Corrupt("upload session".into()))?;
        return shared
            .mutate_records(&[RecordMutation::Write(RecordWrite {
                scope: UPLOAD_SCOPE.into(),
                key: session.upload_id.clone(),
                expected,
                sort_key: session.created_at_ms as i64,
                value,
            })])
            .map(|_| ());
    }
    let root = uploads_root(store);
    fs::create_dir_all(&root).map_err(|_| StoreError::Unavailable("upload store".into()))?;
    let path = session_path(store, &session.upload_id);
    let temporary = root.join(format!(
        ".tmp-{}-{:016x}",
        std::process::id(),
        getrandom::u64().unwrap_or_default()
    ));
    let bytes =
        serde_json::to_vec(session).map_err(|_| StoreError::Corrupt("upload session".into()))?;
    fs::write(&temporary, &bytes).map_err(|_| StoreError::Unavailable("upload store".into()))?;
    fs::rename(&temporary, &path).map_err(|_| {
        let _ = fs::remove_file(&temporary);
        StoreError::Unavailable("upload store".into())
    })
}

fn list_sessions(store: &PluginStore) -> Result<Vec<(UploadSession, u64)>, PluginError> {
    if let Some(shared) = &store.shared {
        let records = shared
            .list_records(UPLOAD_SCOPE, "", RecordOrder::OrdinalAscending, 64, 0)
            .map_err(|_| store_failed())?;
        let mut sessions = Vec::with_capacity(records.len());
        for record in records {
            let session: UploadSession = serde_json::from_value(record.value)
                .map_err(|_| invalid("upload_state_corrupt"))?;
            sessions.push((session, record.revision));
        }
        return Ok(sessions);
    }
    let root = uploads_root(store);
    let entries = match fs::read_dir(&root) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(_) => return Err(store_failed()),
    };
    let mut sessions = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|value| value.to_str()) != Some("json") {
            continue;
        }
        let Some(stem) = path.file_stem().and_then(|value| value.to_str()) else {
            continue;
        };
        if !valid_upload_id(stem) {
            continue;
        }
        let Ok(bytes) = fs::read(&path) else { continue };
        let Ok(session) = serde_json::from_slice::<UploadSession>(&bytes) else {
            continue;
        };
        if session.upload_id == stem {
            sessions.push((session, 0));
        }
    }
    sessions.sort_by_key(|left| left.0.created_at_ms);
    Ok(sessions)
}

fn read_chunk(store: &PluginStore, session: &UploadSession, index: u64) -> Option<Vec<u8>> {
    let expected = session.chunks.iter().find(|chunk| chunk.index == index)?;
    let bytes = if let Some(shared) = &store.shared {
        let record = shared
            .get_record(UPLOAD_CHUNK_SCOPE, &chunk_key(&session.upload_id, index))
            .ok()
            .flatten()?;
        let text = record.value.get("hex").and_then(Value::as_str)?;
        hex_decode(text).ok()?
    } else {
        fs::read(chunk_path(store, &session.upload_id, index)).ok()?
    };
    (bytes.len() as u64 == expected.size && sha256_hex(&bytes) == expected.sha256).then_some(bytes)
}

fn remove_upload_files(store: &PluginStore, session: &UploadSession, revision: u64) {
    if let Some(shared) = &store.shared {
        for chunk in &session.chunks {
            let key = chunk_key(&session.upload_id, chunk.index);
            let expected = shared
                .get_record(UPLOAD_CHUNK_SCOPE, &key)
                .ok()
                .flatten()
                .map(|record| ExpectedRevision::Revision(record.revision))
                .unwrap_or(ExpectedRevision::Any);
            if let Err(error) = shared.mutate_records(&[RecordMutation::Delete(DeleteRecord {
                scope: UPLOAD_CHUNK_SCOPE.into(),
                key,
                expected,
            })]) && !matches!(error, StoreError::Conflict(_) | StoreError::Fenced(_))
            {
                // A later purge retries; cleanup never turns a committed
                // import into a reported failure.
                eprintln!(
                    r#"{{"event":"plugin_upload_cleanup_pending","upload":"{}"}}"#,
                    session.upload_id
                );
            }
        }
        if let Err(error) = shared.mutate_records(&[RecordMutation::Delete(DeleteRecord {
            scope: UPLOAD_SCOPE.into(),
            key: session.upload_id.clone(),
            expected: ExpectedRevision::Revision(revision),
        })]) && !matches!(error, StoreError::Conflict(_) | StoreError::Fenced(_))
        {
            eprintln!(
                r#"{{"event":"plugin_upload_cleanup_pending","upload":"{}"}}"#,
                session.upload_id
            );
        }
        return;
    }
    let _ = fs::remove_dir_all(chunk_dir(store, &session.upload_id));
    let _ = fs::remove_file(session_path(store, &session.upload_id));
}

/// Delete only staged chunks, keeping the session record (shared) or session
/// file (local) as a commit marker until it expires or is aborted.
fn remove_chunks_only(store: &PluginStore, session: &UploadSession) {
    if let Some(shared) = &store.shared {
        for chunk in &session.chunks {
            let key = chunk_key(&session.upload_id, chunk.index);
            let expected = shared
                .get_record(UPLOAD_CHUNK_SCOPE, &key)
                .ok()
                .flatten()
                .map(|record| ExpectedRevision::Revision(record.revision))
                .unwrap_or(ExpectedRevision::Any);
            let _ = shared.mutate_records(&[RecordMutation::Delete(DeleteRecord {
                scope: UPLOAD_CHUNK_SCOPE.into(),
                key,
                expected,
            })]);
        }
        return;
    }
    let _ = fs::remove_dir_all(chunk_dir(store, &session.upload_id));
}

/// Persist the commit marker after a successful registration and then drop
/// the staged chunks. Returns false when the marker could not be written so
/// the caller can fall back to full cleanup.
fn mark_committed(
    store: &PluginStore,
    session: &UploadSession,
    revision: u64,
    committed: &Value,
) -> bool {
    let mut updated = session.clone();
    updated.committed = Some(committed.clone());
    updated.chunks.clear();
    let written = if let Some(shared) = &store.shared {
        let Ok(value) = serde_json::to_value(&updated) else {
            return false;
        };
        shared
            .mutate_records(&[RecordMutation::Write(RecordWrite {
                scope: UPLOAD_SCOPE.into(),
                key: session.upload_id.clone(),
                expected: ExpectedRevision::Revision(revision),
                sort_key: session.created_at_ms as i64,
                value,
            })])
            .is_ok()
    } else {
        write_session(store, &updated, ExpectedRevision::Any).is_ok()
    };
    if written {
        remove_chunks_only(store, session);
    }
    written
}

/// Delete expired or aborted staging state. A committed install never depends
/// on staging records, so a failed/partial cleanup cannot create a half
/// install or visible catalog change.
fn purge_expired(store: &PluginStore, now: u64) -> Result<(), PluginError> {
    for (session, revision) in list_sessions(store)? {
        if session.expires_at_ms.saturating_add(UPLOAD_GRACE_MS) < now {
            remove_upload_files(store, &session, revision);
        }
    }
    Ok(())
}

fn cleanup(store: &PluginStore, upload_id: &str) -> Result<(), PluginError> {
    if let Some((session, revision)) = load_session(store, upload_id)? {
        remove_upload_files(store, &session, revision);
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Public staging operations.
// ---------------------------------------------------------------------------

/// Begin a chunked upload. The body is not uploaded here: only bounded
/// metadata is persisted and an expiring upload id is returned.
pub(crate) fn begin_upload(
    store: &PluginStore,
    owner: &str,
    file_name: Option<&str>,
    size: u64,
    chunk_size: Option<u64>,
    declared_sha256: Option<&str>,
) -> Result<Value, PluginError> {
    if size == 0 || size > MAX_ARCHIVE_BYTES {
        return Err(detail(
            "package_too_large",
            Some("/size".into()),
            Some(format!(
                "package must be 1..={MAX_ARCHIVE_BYTES} bytes (received {size})"
            )),
        ));
    }
    let chunk_size = chunk_size.unwrap_or(MAX_UPLOAD_CHUNK_BYTES);
    if !(MIN_UPLOAD_CHUNK_BYTES..=MAX_UPLOAD_CHUNK_BYTES).contains(&chunk_size) {
        return Err(detail(
            "invalid_chunk_size",
            Some("/chunkSize".into()),
            Some(format!(
                "chunkSize must be {MIN_UPLOAD_CHUNK_BYTES}..={MAX_UPLOAD_CHUNK_BYTES}"
            )),
        ));
    }
    let chunk_count = size.div_ceil(chunk_size);
    if chunk_count > MAX_UPLOAD_CHUNKS {
        return Err(detail(
            "chunk_size_too_small",
            Some("/chunkSize".into()),
            Some(format!(
                "at most {MAX_UPLOAD_CHUNKS} chunks; choose a larger chunkSize"
            )),
        ));
    }
    if let Some(sha) = declared_sha256
        && !valid_sha256(sha)
    {
        return Err(invalid("invalid_sha256"));
    }
    let file_name = match file_name {
        Some(name) => {
            let trimmed = name.trim();
            let base = trimmed
                .rsplit(['/', '\\'])
                .next()
                .unwrap_or("")
                .trim()
                .to_owned();
            if base.is_empty()
                || base.chars().count() > MAX_FILE_NAME_CHARS
                || base.chars().any(char::is_control)
            {
                None
            } else {
                Some(base)
            }
        }
        None => None,
    };
    let now = now_ms();
    purge_expired(store, now)?;
    let sessions = list_sessions(store)?;
    let active: Vec<&UploadSession> = sessions
        .iter()
        .map(|(session, _)| session)
        // Commit markers keep no chunks and no staging quota; only uploads
        // that still hold staged bytes count toward the active-session bound.
        .filter(|session| {
            session.committed.is_none()
                && session.expires_at_ms.saturating_add(UPLOAD_GRACE_MS) >= now
        })
        .collect();
    if active.len() >= MAX_ACTIVE_UPLOADS {
        return Err(detail(
            "too_many_uploads",
            None,
            Some(format!(
                "at most {MAX_ACTIVE_UPLOADS} uploads may be staging at once; wait for expiry or abort one"
            )),
        ));
    }
    let staged: u64 = active.iter().map(|session| session.size).sum();
    if staged.saturating_add(size) > MAX_STAGED_BYTES {
        return Err(detail(
            "upload_quota_exceeded",
            None,
            Some(format!(
                "staged bytes would exceed {MAX_STAGED_BYTES}; abort an upload or wait for expiry"
            )),
        ));
    }
    let mut upload_id = String::new();
    for _ in 0..8 {
        let candidate = format!(
            "{:016x}{:016x}",
            getrandom::u64().unwrap_or_default(),
            getrandom::u64().unwrap_or_default()
        );
        if load_session(store, &candidate)?.is_none() {
            upload_id = candidate;
            break;
        }
    }
    if upload_id.is_empty() {
        return Err(store_failed());
    }
    let session = UploadSession {
        upload_id: upload_id.clone(),
        file_name,
        size,
        chunk_size,
        chunk_count,
        declared_sha256: declared_sha256.map(str::to_owned),
        owner: owner.to_owned(),
        created_at_ms: now,
        expires_at_ms: now.saturating_add(UPLOAD_TTL_MS),
        chunks: Vec::new(),
        committed: None,
    };
    write_session(store, &session, ExpectedRevision::Missing).map_err(|_| store_failed())?;
    Ok(json!({
        "uploadId": upload_id,
        "chunkSize": chunk_size,
        "chunkCount": chunk_count,
        "size": size,
        "received": [],
        "missing": (0..chunk_count).collect::<Vec<_>>(),
        "complete": false,
        "status": "uploading",
        "createdAtMs": now,
        "expiresAtMs": session.expires_at_ms,
        "implicitPreview": false,
        "note": "会话已登记但尚未上传任何块；未写目录、未写制品对象、未执行插件代码。",
    }))
}

/// Store one chunk. Re-sending the same index with the same bytes is
/// idempotent; the same index with different bytes is a conflict. The chunk
/// record and the session's received list commit in one mutation batch.
pub(crate) fn put_chunk(
    store: &PluginStore,
    upload_id: &str,
    index: u64,
    hex_data: &str,
    declared_sha256: Option<&str>,
) -> Result<Value, PluginError> {
    if !valid_upload_id(upload_id) {
        return Err(invalid("invalid_upload_id"));
    }
    let bytes = hex_decode(hex_data)?;
    if let Some(sha) = declared_sha256
        && !valid_sha256(sha)
    {
        return Err(invalid("invalid_sha256"));
    }
    let now = now_ms();
    for attempt in 0..16 {
        let Some((mut session, revision)) = load_session(store, upload_id)? else {
            return Err(invalid("upload_not_found"));
        };
        if session.committed.is_some() {
            return Err(invalid("upload_already_committed"));
        }
        if session.expires_at_ms.saturating_add(UPLOAD_GRACE_MS) < now {
            let _ = cleanup(store, upload_id);
            return Err(detail(
                "upload_expired",
                None,
                Some("upload session expired; start a new upload".into()),
            ));
        }
        if index >= session.chunk_count {
            return Err(invalid("invalid_chunk_index"));
        }
        let expected = total_for_chunk(&session, index);
        if bytes.len() as u64 != expected {
            return Err(detail(
                "invalid_chunk_size",
                Some("/data".into()),
                Some(format!(
                    "chunk {index} must contain {expected} bytes (received {})",
                    bytes.len()
                )),
            ));
        }
        let digest = sha256_hex(&bytes);
        if let Some(sha) = declared_sha256
            && sha != digest
        {
            return Err(detail(
                "upload_chunk_digest_mismatch",
                Some("/sha256".into()),
                Some(format!("chunk {index} does not match its declared sha256")),
            ));
        }
        if let Some(existing) = session.chunks.iter().find(|chunk| chunk.index == index) {
            if existing.sha256 == digest {
                return Ok(json!({
                    "uploadId": upload_id,
                    "index": index,
                    "sha256": digest,
                    "replayed": true,
                    "receivedCount": session.chunks.len(),
                    "chunkCount": session.chunk_count,
                    "complete": session.chunks.len() as u64 == session.chunk_count,
                }));
            }
            return Err(detail(
                "upload_chunk_conflict",
                Some("/index".into()),
                Some(format!(
                    "chunk {index} was already received with different bytes; abort and restart if the package changed"
                )),
            ));
        }
        let mut updated = session.clone();
        updated.chunks.push(UploadChunk {
            index,
            sha256: digest.clone(),
            size: bytes.len() as u64,
        });
        updated.chunks.sort_by_key(|chunk| chunk.index);
        if let Some(shared) = &store.shared {
            let chunk_value = json!({
                "index": index,
                "sha256": digest,
                "size": bytes.len() as u64,
                "hex": hex_data,
            });
            let writes = [
                RecordMutation::Write(RecordWrite {
                    scope: UPLOAD_CHUNK_SCOPE.into(),
                    key: chunk_key(upload_id, index),
                    expected: ExpectedRevision::Missing,
                    sort_key: index as i64,
                    value: chunk_value,
                }),
                RecordMutation::Write(RecordWrite {
                    scope: UPLOAD_SCOPE.into(),
                    key: upload_id.to_owned(),
                    expected: ExpectedRevision::Revision(revision),
                    sort_key: session.created_at_ms as i64,
                    value: session_value(&updated)?,
                }),
            ];
            match shared.mutate_records(&writes) {
                Ok(_) => {}
                Err(StoreError::Conflict(_) | StoreError::Fenced(_)) => {
                    if attempt == 15 {
                        return Err(store_failed());
                    }
                    // Another chunk (or a duplicate of this one) won; re-read
                    // the session so idempotency/conflict is decided on fresh
                    // state and the contribution is never lost.
                    continue;
                }
                Err(_) => return Err(store_failed()),
            }
        } else {
            let directory = chunk_dir(store, upload_id);
            fs::create_dir_all(&directory).map_err(|_| store_failed())?;
            let path = chunk_path(store, upload_id, index);
            if path.exists() {
                let existing = fs::read(&path).map_err(|_| store_failed())?;
                if sha256_hex(&existing) != digest {
                    return Err(invalid("upload_chunk_conflict"));
                }
            } else {
                let temporary = directory.join(format!(
                    ".tmp-{}-{:016x}",
                    std::process::id(),
                    getrandom::u64().unwrap_or_default()
                ));
                fs::write(&temporary, &bytes).map_err(|_| store_failed())?;
                fs::rename(&temporary, &path).map_err(|_| store_failed())?;
            }
            write_session(store, &updated, ExpectedRevision::Any).map_err(|_| store_failed())?;
        }
        session = updated;
        return Ok(json!({
            "uploadId": upload_id,
            "index": index,
            "sha256": digest,
            "replayed": false,
            "receivedCount": session.chunks.len(),
            "chunkCount": session.chunk_count,
            "complete": session.chunks.len() as u64 == session.chunk_count,
        }));
    }
    Err(store_failed())
}

pub(crate) fn upload_status(store: &PluginStore, upload_id: &str) -> Result<Value, PluginError> {
    if !valid_upload_id(upload_id) {
        return Err(invalid("invalid_upload_id"));
    }
    let Some((session, _)) = load_session(store, upload_id)? else {
        return Err(invalid("upload_not_found"));
    };
    if session.committed.is_some() {
        return Err(detail(
            "upload_already_committed",
            None,
            Some("this upload was already confirmed and registered; retry commit for an idempotent result or start a new upload".into()),
        ));
    }
    if session.expires_at_ms.saturating_add(UPLOAD_GRACE_MS) < now_ms() {
        let _ = cleanup(store, upload_id);
        return Err(detail(
            "upload_expired",
            None,
            Some("upload session expired; start a new upload".into()),
        ));
    }
    let mut view = session_view(&session);
    view["owner"] = json!(session.owner);
    view["note"] = json!("仅列出已收到的块序号与缺失块；不会触发解析、安装或插件执行。");
    Ok(view)
}

pub(crate) fn abort_upload(store: &PluginStore, upload_id: &str) -> Result<Value, PluginError> {
    if !valid_upload_id(upload_id) {
        return Err(invalid("invalid_upload_id"));
    }
    let existed = load_session(store, upload_id)?.is_some();
    cleanup(store, upload_id)?;
    Ok(json!({
        "uploadId": upload_id,
        "aborted": existed,
        "idempotent": !existed,
        "note": "已删除该会话的暂存块；未登记任何插件版本、未删除历史制品。",
    }))
}

/// Reassemble and verify every chunk. Missing chunks are reported so a client
/// can resume from the exact indices returned by `status`.
fn assemble(store: &PluginStore, session: &UploadSession) -> Result<Vec<u8>, PluginError> {
    let missing = missing_indices(session);
    if !missing.is_empty() {
        return Err(detail(
            "upload_incomplete",
            None,
            Some(format!("missing chunks: {missing:?}")),
        ));
    }
    let mut bytes = Vec::with_capacity(session.size as usize);
    for index in 0..session.chunk_count {
        let Some(chunk) = read_chunk(store, session, index) else {
            return Err(detail(
                "upload_corrupt",
                Some(format!("/chunks/{index}")),
                Some(format!(
                    "stored chunk {index} is missing or does not match its recorded sha256; abort and re-upload"
                )),
            ));
        };
        bytes.extend_from_slice(&chunk);
    }
    if bytes.len() as u64 != session.size || sha256_hex(&bytes).len() != 64 {
        return Err(invalid("upload_size_mismatch"));
    }
    if let Some(declared) = &session.declared_sha256 {
        let actual = sha256_hex(&bytes);
        if actual != *declared {
            return Err(detail(
                "upload_digest_mismatch",
                None,
                Some(format!(
                    "assembled archive sha256 {actual} does not match declared {declared}"
                )),
            ));
        }
    }
    Ok(bytes)
}

// ---------------------------------------------------------------------------
// Offline dependency resolution and trust assessment.
// ---------------------------------------------------------------------------

/// Resolve declared dependencies against the installed catalog only. A
/// dependency is satisfied by an installed, enabled, not-uninstalled version
/// whose semver matches the constraint. Resolution is transitive and
/// bounded by the number of distinct `(id, constraint)` edges.
pub(crate) fn dependency_report(
    records: &[PluginRecord],
    manifest: &Manifest,
    root_id: &str,
    root_version: &str,
) -> Vec<Value> {
    let mut report = Vec::new();
    let mut seen = BTreeSet::new();
    let mut queue: VecDeque<(PluginDependency, String)> = manifest
        .dependencies
        .iter()
        .map(|dependency| (dependency.clone(), format!("{root_id}@{root_version}")))
        .collect();
    while let Some((dependency, required_by)) = queue.pop_front() {
        let edge = format!("{}@{}", dependency.id, dependency.constraint);
        if !seen.insert(edge) {
            continue;
        }
        let installed: Vec<&PluginRecord> = records
            .iter()
            .filter(|record| {
                record.artifact.id == dependency.id && dependency.matches(&record.artifact.version)
            })
            .collect();
        let enabled = installed
            .iter()
            .copied()
            .find(|record| record.enabled && !record.uninstalled);
        let (state, resolved): (&str, Option<&PluginRecord>) = if let Some(record) = enabled {
            ("satisfied", Some(record))
        } else if installed.iter().any(|record| !record.uninstalled) {
            (
                "disabled",
                installed.iter().copied().find(|record| !record.uninstalled),
            )
        } else if let Some(record) = installed.first() {
            ("uninstalled", Some(*record))
        } else {
            ("missing", None)
        };
        report.push(json!({
            "id": dependency.id,
            "constraint": dependency.constraint,
            "requiredBy": required_by,
            "state": state,
            "satisfied": state == "satisfied",
            "resolvedVersion": resolved.map(|record| record.artifact.version.clone()),
            "installedVersions": installed.iter().map(|record| record.artifact.version.clone()).collect::<Vec<_>>(),
            "message": match state {
                "satisfied" => format!("已安装并启用 {}@{}", dependency.id, resolved.map(|record| record.artifact.version.as_str()).unwrap_or("?")),
                "disabled" => format!("{} 已安装但对应版本未启用；启用依赖后再继续", dependency.id),
                "uninstalled" => format!("{} 仅剩已卸载的历史记录；重新导入并启用依赖后再继续", dependency.id),
                _ => format!("缺少依赖 {}（约束 {}）；需先离线导入并启用匹配版本", dependency.id, dependency.constraint),
            },
        }));
        if let Some(record) = enabled {
            for next in &record.manifest.dependencies {
                queue.push_back((
                    next.clone(),
                    format!("{}@{}", record.artifact.id, record.artifact.version),
                ));
            }
        }
    }
    report.sort_by(|left, right| {
        left["requiredBy"]
            .as_str()
            .unwrap_or("")
            .cmp(right["requiredBy"].as_str().unwrap_or(""))
            .then_with(|| {
                left["id"]
                    .as_str()
                    .unwrap_or("")
                    .cmp(right["id"].as_str().unwrap_or(""))
            })
            .then_with(|| {
                left["constraint"]
                    .as_str()
                    .unwrap_or("")
                    .cmp(right["constraint"].as_str().unwrap_or(""))
            })
    });
    report
}

/// Require every declared dependency (transitively) to be satisfied. Used by
/// import commit/preview and by version switching, never by MCP/network.
pub(crate) fn require_dependencies(
    records: &[PluginRecord],
    manifest: &Manifest,
    id: &str,
    version: &str,
) -> Result<Vec<Value>, PluginError> {
    let report = dependency_report(records, manifest, id, version);
    if let Some(blocked) = report.iter().find(|item| item["satisfied"] != json!(true)) {
        let state = blocked["state"].as_str().unwrap_or("missing");
        let code = match state {
            "disabled" => "dependency_disabled",
            "uninstalled" => "dependency_uninstalled",
            _ => "dependency_missing",
        };
        let message = format!(
            "{id}@{version} 需要 {} {}（由 {} 声明）：{}",
            blocked["id"].as_str().unwrap_or("?"),
            blocked["constraint"].as_str().unwrap_or("?"),
            blocked["requiredBy"].as_str().unwrap_or("?"),
            blocked["message"].as_str().unwrap_or("依赖未满足")
        );
        return Err(detail(
            code,
            Some("/plugin/dependencies".into()),
            Some(message),
        ));
    }
    Ok(report)
}

/// Trust assessment for offline import. The catalog never fabricates a code
/// signature: WASM packages are trusted through static SDK validation, native
/// executables still require the Worker's signed `flowra.native.v1` policy at
/// execution time, and legacy Python process packages are refused on this
/// channel (their existing trusted CLI/API channel and fixed records remain).
pub(crate) fn import_trust(package: &Package) -> Result<Value, PluginError> {
    if package.manifest.process_plugin() {
        return Err(detail(
            "untrusted_package",
            Some("/plugin/permissions".into()),
            Some(
                "browser/offline import does not accept legacy Python process plugins; use the existing trusted plugins.install channel with a Worker grant, or migrate to a Rust WASM/native package"
                    .into(),
            ),
        ));
    }
    if package.manifest.native_plugin() {
        return Ok(json!({
            "state": "worker-signed-policy-required",
            "packageVerified": true,
            "requiresWorkerPolicy": true,
            "trustedAtExecution": false,
            "note": "原生可执行文件已通过静态格式/权限校验；导入只登记目录与固定摘要，不启动进程。Worker 必须用签名的 flowra.native.v1 策略按固定摘要授权后才会执行；未授权时 Worker 不执行。",
        }));
    }
    Ok(json!({
        "state": "static-sdk-v1",
        "packageVerified": true,
        "requiresWorkerPolicy": false,
        "trustedAtExecution": true,
        "note": "WASM 已通过 SDK v1 静态校验（版本、导入/导出签名、权限）；导入不实例化模块、不调用入口、不访问文件或网络。",
    }))
}

fn execution_of(manifest: &Manifest) -> &'static str {
    if manifest.native_plugin() {
        "native"
    } else if manifest.process_plugin() {
        "python"
    } else {
        "wasm"
    }
}

fn signature_view(digest: &str) -> Value {
    json!({
        "algorithm": "sha256",
        "digest": digest,
        "digestScope": "可执行产物字节（plugin.wasm / plugin.bin）的 SHA-256；不覆盖清单与表单。",
        "signed": false,
        "signatureAvailable": false,
        "note": "离线导入不生成独立代码签名；固定摘要 + Worker 签名原生策略是当前信任链。摘要不是代码签名证明。",
    })
}

/// Build the static preview for an assembled archive. No catalog record is
/// written here; `canCommit` is advisory and re-checked atomically at commit.
fn preview_bytes(
    store: &PluginStore,
    bytes: &[u8],
    upload: Option<&UploadSession>,
) -> Result<Value, PluginError> {
    let archive_sha256 = sha256_hex(bytes);
    let package = Package::load_import(bytes.to_vec())?;
    let trust = import_trust(&package)?;
    let records = store.list()?;
    let manifest = &package.manifest;
    let existing = records.iter().find(|record| {
        record.artifact.id == manifest.id && record.artifact.version == manifest.version
    });
    let mut blocking = Vec::new();
    let conflict = match existing {
        None => json!({
            "state": "new",
            "existingDigest": Value::Null,
            "existingUninstalled": false,
            "message": format!("{}@{} 尚未登记；确认后新增一个不可变版本。", manifest.id, manifest.version),
        }),
        Some(existing) if existing.artifact.digest != package.digest => {
            blocking.push(json!({
                "code": "version_conflict",
                "path": "/plugin/version",
                "message": format!(
                    "{}@{} 已登记不同摘要（{}）；同版异摘要不可覆盖，请提升版本号。",
                    manifest.id,
                    manifest.version,
                    &existing.artifact.digest[..12]
                ),
            }));
            json!({
                "state": "version_conflict",
                "existingDigest": existing.artifact.digest,
                "existingUninstalled": existing.uninstalled,
                "message": "同 id@version 已登记不同摘要；拒绝覆盖，旧版与运行中固定版本保持不变。",
            })
        }
        Some(existing)
            if existing.manifest != package.manifest || existing.form != package.form =>
        {
            blocking.push(json!({
                "code": "version_conflict",
                "path": "/plugin",
                "message": format!(
                    "{}@{} 的产物摘要相同，但清单或表单不同；同版不可变更元数据。",
                    manifest.id, manifest.version
                ),
            }));
            json!({
                "state": "version_conflict",
                "existingDigest": existing.artifact.digest,
                "existingUninstalled": existing.uninstalled,
                "message": "同版同摘要但清单/表单不同；拒绝覆盖。",
            })
        }
        Some(existing) if existing.uninstalled => json!({
            "state": "restore",
            "existingDigest": existing.artifact.digest,
            "existingUninstalled": true,
            "message": "同版同摘要已存在且处于已卸载状态；确认后恢复为已启用（不新建第二份制品）。",
        }),
        Some(existing) => json!({
            "state": "idempotent",
            "existingDigest": existing.artifact.digest,
            "existingUninstalled": false,
            "message": "同版同摘要已登记；确认不会新建或改写记录（幂等），仅清理上传暂存。",
        }),
    };
    let dependencies = dependency_report(&records, manifest, &manifest.id, &manifest.version);
    for dependency in &dependencies {
        if dependency["satisfied"] != json!(true) {
            let state = dependency["state"].as_str().unwrap_or("missing");
            let code = match state {
                "disabled" => "dependency_disabled",
                "uninstalled" => "dependency_uninstalled",
                _ => "dependency_missing",
            };
            blocking.push(json!({
                "code": code,
                "path": "/plugin/dependencies",
                "message": dependency["message"],
            }));
        }
    }
    if manifest.native_plugin() {
        blocking.push(json!({
            "code": "worker_policy_required_for_execution",
            "path": "/plugin/permissions",
            "message": "原生包需 Worker 签名策略授权后才可执行；登记本身不授权、不启动进程。",
        }));
    }
    // A native policy note is informational, not a blocking conflict: remove
    // it from `blocking` and keep it in `warnings` so `canCommit` is accurate.
    let (blocking, warnings): (Vec<Value>, Vec<Value>) = blocking
        .into_iter()
        .partition(|item| item["code"] != "worker_policy_required_for_execution");
    let can_commit = blocking.is_empty()
        && !matches!(
            conflict["state"].as_str(),
            Some("version_conflict") | Some("variant_conflict")
        );
    let mut warnings: Vec<Value> = warnings;
    if manifest.native_plugin() {
        warnings.push(json!({
            "code": "worker_policy_required_for_execution",
            "message": "确认登记后，Worker 仍需签名的 flowra.native.v1 策略授权该固定摘要才会执行；导入不会启动进程或联网。",
        }));
    }
    warnings.push(json!({
        "code": "worker_reload_required",
        "message": "登记只写目录与制品对象；Worker 需重载目录并重新注册后，新版本才会出现在可调度快照中（运行时加载由 T12 负责）。",
    }));
    let catalog_revision = store.current_revision()?;
    let mut value = json!({
        "id": manifest.id,
        "name": manifest.name,
        "version": manifest.version,
        "digest": package.digest,
        "archiveSha256": archive_sha256,
        "archiveBytes": bytes.len(),
        "type": manifest.kind.as_str(),
        "category": manifest.category,
        "description": manifest.description,
        "sdkVersion": manifest.sdk_version,
        "permissions": manifest.permissions,
        "execution": execution_of(manifest),
        "manifest": manifest,
        "form": package.form,
        "trust": trust,
        "signature": signature_view(&package.digest),
        "signatureNote": "目录不伪造独立签名；WASM 为静态 SDK 校验，原生为 Worker 签名策略按固定摘要授权。",
        "conflict": conflict,
        "dependencies": dependencies,
        "blocking": blocking,
        "warnings": warnings,
        "canCommit": can_commit,
        "requiresConfirmation": true,
        "catalogRevision": catalog_revision,
        "source": {
            "channel": "upload",
            "label": "浏览器离线导入（分阶段上传）",
            "recorded": true,
            "pathAvailable": false,
            "archiveSha256": archive_sha256,
            "note": "只记录离线导入渠道与归档摘要，不持久化本机来源路径；不复用本地 plugins.install 路径。",
        },
        "dependenciesDeclared": manifest.dependencies.len(),
        "next": if can_commit { "确认后将原子登记该版本；Worker 需重载目录后注册。" } else { "先解决 blocking 中的冲突/依赖，再重新预览或中止上传。" },
    });
    if let Some(session) = upload {
        value["upload"] = json!({
            "uploadId": session.upload_id,
            "fileName": session.file_name,
            "size": session.size,
            "chunkSize": session.chunk_size,
            "chunkCount": session.chunk_count,
            "receivedCount": session.chunks.len(),
            "owner": session.owner,
        });
    }
    if manifest.native_plugin() {
        value["requiresNativePolicy"] = json!(true);
    }
    Ok(value)
}

/// Preview one fully staged upload. Parsing, trust checks, dependency
/// resolution and conflict detection are static and side-effect free.
pub(crate) fn preview_upload(store: &PluginStore, upload_id: &str) -> Result<Value, PluginError> {
    if !valid_upload_id(upload_id) {
        return Err(invalid("invalid_upload_id"));
    }
    let Some((session, _)) = load_session(store, upload_id)? else {
        return Err(invalid("upload_not_found"));
    };
    if session.committed.is_some() {
        return Err(detail(
            "upload_already_committed",
            None,
            Some("this upload was already confirmed and registered; retry commit for an idempotent result or start a new upload".into()),
        ));
    }
    if session.expires_at_ms.saturating_add(UPLOAD_GRACE_MS) < now_ms() {
        let _ = cleanup(store, upload_id);
        return Err(detail(
            "upload_expired",
            None,
            Some("upload session expired; start a new upload".into()),
        ));
    }
    let bytes = assemble(store, &session)?;
    let mut value = preview_bytes(store, &bytes, Some(&session))?;
    value["previewedAtMs"] = json!(now_ms());
    value["note"] = json!(
        "预览只做静态解析与目录比对：未写目录、未写制品对象、未执行插件代码、未联网。确认前不会登记。"
    );
    Ok(value)
}

/// Confirm one staged upload. Re-assembles and re-validates the exact bytes
/// against the preview digest, re-checks dependencies and conflicts, then
/// registers through the existing atomic `PluginStore::install`. Staging is
/// cleaned afterwards; a cleanup failure never hides or rolls back the commit.
pub(crate) fn commit_upload(
    store: &mut PluginStore,
    upload_id: &str,
    expected_digest: &str,
    expected_archive_sha256: &str,
) -> Result<Value, PluginError> {
    if !valid_upload_id(upload_id) {
        return Err(invalid("invalid_upload_id"));
    }
    if !valid_sha256(expected_digest) || !valid_sha256(expected_archive_sha256) {
        return Err(invalid("invalid_preview_digest"));
    }
    let Some((session, session_revision)) = load_session(store, upload_id)? else {
        return Err(invalid("upload_not_found"));
    };
    if let Some(committed) = &session.committed {
        let same = committed["digest"].as_str() == Some(expected_digest)
            && committed["archiveSha256"].as_str() == Some(expected_archive_sha256);
        if !same {
            return Err(detail(
                "preview_mismatch",
                None,
                Some("this upload was confirmed with different digests; start a new upload".into()),
            ));
        }
        let id = committed["id"].as_str().unwrap_or_default();
        let version = committed["version"].as_str().unwrap_or_default();
        let record = store
            .get(id, version)?
            .ok_or_else(|| invalid("upload_not_found"))?;
        return Ok(json!({
            "uploadId": upload_id,
            "created": false,
            "restored": false,
            "idempotent": true,
            "revision": store.current_revision()?,
            "archiveSha256": expected_archive_sha256,
            "digest": record.artifact.digest,
            "manifest": record.manifest,
            "form": record.form,
            "plugin": crate::runtime::plugin_summary(&record),
            "note": "重复确认（幂等）：该上传此前已成功登记；未再次改写目录记录，也不会重复写入制品。",
        }));
    }
    if session.expires_at_ms.saturating_add(UPLOAD_GRACE_MS) < now_ms() {
        let _ = cleanup(store, upload_id);
        return Err(detail(
            "upload_expired",
            None,
            Some("upload session expired; start a new upload".into()),
        ));
    }
    let bytes = assemble(store, &session)?;
    let archive_sha256 = sha256_hex(&bytes);
    if archive_sha256 != expected_archive_sha256 {
        return Err(detail(
            "preview_mismatch",
            None,
            Some("staged archive changed after preview; preview again before confirming".into()),
        ));
    }
    let package = Package::load_import(bytes)?;
    if package.digest != expected_digest {
        return Err(detail(
            "preview_mismatch",
            None,
            Some("artifact digest does not match the previewed package; preview again".into()),
        ));
    }
    import_trust(&package)?;
    let manifest = package.manifest.clone();
    let records = store.list()?;
    require_dependencies(&records, &manifest, &manifest.id, &manifest.version)?;
    let existing_before = store.get(&manifest.id, &manifest.version)?;
    let restored = existing_before.as_ref().is_some_and(|record| {
        record.uninstalled
            && record.artifact.digest == package.digest
            && record.manifest == package.manifest
            && record.form == package.form
    });
    let (record, created) = store.install(package)?;
    let revision = store.current_revision()?;
    // Keep a small commit marker (without chunks) until expiry so concurrent
    // or lost-response retries of this upload return an idempotent result.
    // A failed marker write falls back to full cleanup; either way the
    // catalog record is already complete and staging is never referenced by
    // schedulers. Expired markers/chunks are purged by later `begin` calls.
    let committed_marker = json!({
        "id": record.artifact.id,
        "version": record.artifact.version,
        "digest": record.artifact.digest,
        "archiveSha256": archive_sha256,
        "created": created,
        "restored": restored,
    });
    if !mark_committed(store, &session, session_revision, &committed_marker) {
        let _ = cleanup(store, upload_id);
    }
    Ok(json!({
        "uploadId": upload_id,
        "created": created,
        "restored": restored,
        "idempotent": !created && !restored,
        "revision": revision,
        "archiveSha256": archive_sha256,
        "digest": record.artifact.digest,
        "manifest": record.manifest,
        "form": record.form,
        "plugin": crate::runtime::plugin_summary(&record),
        "note": if created {
            "已原子登记不可变版本、写入内容寻址制品对象并清理暂存；Worker 需重载目录并注册后才可调度（注册不代表运行时已加载，T12）。"
        } else if restored {
            "同版同摘要此前已卸载；本次恢复为已启用并清理暂存，未创建第二份制品。"
        } else {
            "同版同摘要已登记；本次为幂等确认，未改写目录记录，仅清理暂存。"
        },
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hex_roundtrip_and_validation() {
        let bytes = vec![0u8, 1, 0xab, 0xff, 17];
        let encoded = hex_encode(&bytes);
        assert_eq!(encoded, "0001abff11");
        assert_eq!(hex_decode(&encoded).unwrap(), bytes);
        assert_eq!(hex_decode("0").unwrap_err().code, "invalid_chunk_encoding");
        assert_eq!(hex_decode("zz").unwrap_err().code, "invalid_chunk_encoding");
        assert!(valid_upload_id(&"a".repeat(32)));
        assert!(!valid_upload_id(&"A".repeat(32)));
        assert!(!valid_upload_id("short"));
    }
}
