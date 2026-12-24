//! Per-directory exclusive writer. Index and quota are rebuilt from durable
//! names on startup. Mutations run to completion even if HTTP disconnects.
use super::*;
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::ops::Bound::{Excluded, Unbounded};
use std::sync::Mutex;
use std::time::SystemTime;

struct Entry {
    size: u64,
    revision: String,
    touched: SystemTime,
}

#[derive(Default)]
struct Index {
    entries: BTreeMap<String, Entry>,
    bytes: u64,
    halted: bool,
}
pub(super) struct Disk {
    _lock: File,
    pub(super) id: HeaderValue,
    index: Mutex<Index>,
    quota: u64,
    max_objects: usize,
    retention: Duration,
}
fn nonce() -> io::Result<String> {
    let mut buf = [0; 16];
    getrandom::fill(&mut buf).map_err(|_| io::Error::other("cannot generate blob identity"))?;
    Ok(format!("{:032x}", u128::from_be_bytes(buf)))
}
fn sync_dir(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    File::open(path)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}
fn io_failure(error: io::Error) -> StoreFailure {
    StoreFailure::Unavailable(format!("blob disk operation failed: {error}"))
}
fn key(kind: ObjectKind, digest: &str) -> String {
    format!("{kind}/{digest}")
}
impl Disk {
    pub(super) fn open(cfg: &BlobNodeConfig) -> io::Result<Self> {
        fs::create_dir_all(&cfg.data_dir)?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(cfg.data_dir.join(".writer"))?;
        lock.try_lock()
            .map_err(|_| io::Error::other("blob directory is already in use"))?;
        let path = cfg.data_dir.join(".node-id");
        if !path.try_exists()? {
            let tmp = cfg.data_dir.join(".node-id.new");
            let mut file = File::create(&tmp)?;
            file.write_all(nonce()?.as_bytes())?;
            file.sync_all()?;
            drop(file);
            fs::rename(tmp, &path)?;
        }
        let id = fs::read_to_string(path)?;
        if id.len() != 32 || !id.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(io::Error::other("invalid node identity"));
        }
        let mut index = Index::default();
        let root = cfg.data_dir.join("objects").join("v1");
        for kind in ObjectKind::ALL {
            let dir = root.join(kind.as_str());
            fs::create_dir_all(&dir)?;
            for item in fs::read_dir(&dir)? {
                let item = item?;
                if !item.file_type()?.is_file() {
                    return Err(io::Error::other("unexpected entry in blob directory"));
                }
                let digest = item.file_name().to_string_lossy().into_owned();
                if digest.starts_with(".tmp-") {
                    fs::remove_file(item.path())?;
                    continue;
                }
                if validate_digest(&digest).is_err() || index.entries.len() >= cfg.max_objects {
                    return Err(io::Error::other(
                        "invalid blob key or object count exceeds configured quota",
                    ));
                }
                let meta = item.metadata()?;
                index.bytes = index
                    .bytes
                    .checked_add(meta.len())
                    .ok_or_else(|| io::Error::other("blob size overflow"))?;
                index.entries.insert(
                    key(kind, &digest),
                    Entry {
                        size: meta.len(),
                        revision: nonce()?,
                        touched: meta.modified()?,
                    },
                );
            }
            sync_dir(&dir)?;
        }
        sync_dir(&root)?;
        sync_dir(&cfg.data_dir.join("objects"))?;
        sync_dir(&cfg.data_dir)?;
        Ok(Self {
            _lock: lock,
            id: HeaderValue::from_str(&id).map_err(io::Error::other)?,
            index: Mutex::new(index),
            quota: cfg.quota_bytes,
            max_objects: cfg.max_objects,
            retention: Duration::from_secs(cfg.retention_secs),
        })
    }
    pub(super) fn store(
        &self,
        state: &NodeState,
        kind: ObjectKind,
        digest: &str,
        body: &[u8],
        repair: bool,
    ) -> Result<bool, StoreFailure> {
        let path = state.object_path(kind, digest);
        let dir = path.parent().expect("object directory");
        let key = key(kind, digest);
        let mut index = self
            .index
            .lock()
            .map_err(|_| StoreFailure::Unavailable("disk unavailable".into()))?;
        if index.halted {
            return Err(StoreFailure::Unavailable(
                "disk requires restart and reconciliation".into(),
            ));
        }
        let revision = nonce().map_err(io_failure)?;
        let size = body.len() as u64;
        let exists = path.try_exists().map_err(io_failure)?;
        let mut valid = false;
        if exists {
            let mut file = File::open(&path).map_err(io_failure)?;
            if file.metadata().map_err(io_failure)?.len() == size {
                let mut buf = vec![0; body.len().min(65536)];
                valid = true;
                for chunk in body.chunks(65536) {
                    let slice = &mut buf[..chunk.len()];
                    file.read_exact(slice).map_err(io_failure)?;
                    if slice != chunk {
                        valid = false;
                        break;
                    }
                }
            }
            if !valid && !repair {
                return Err(StoreFailure::Conflict("existing replica is corrupt".into()));
            }
        }
        let old = index.entries.get(&key).map_or(0, |e| e.size);
        let next = (index.bytes - old)
            .checked_add(size)
            .ok_or(StoreFailure::Quota)?;
        if !valid
            && (next > self.quota
                || (!index.entries.contains_key(&key) && index.entries.len() >= self.max_objects))
        {
            return Err(StoreFailure::Quota);
        }
        if !valid {
            let tmp = dir.join(format!(".tmp-{revision}"));
            let mut file = File::create_new(&tmp).map_err(io_failure)?;
            let result = (|| -> io::Result<()> {
                file.write_all(body)?;
                file.sync_all()?;
                drop(file);
                if exists {
                    // Only a verified quorum repair may replace damaged bytes.
                    fs::rename(&tmp, &path)
                } else {
                    fs::hard_link(&tmp, &path)
                }
            })();
            let cleanup = fs::remove_file(&tmp);
            if let Err(e) = cleanup
                && e.kind() != io::ErrorKind::NotFound
            {
                // Stop accepting writes until restart cleanup reconciles disk usage.
                index.halted = true;
                return Err(io_failure(e));
            }
            result.map_err(io_failure)?;
        }
        let touched = SystemTime::now();
        index.bytes = next;
        index.entries.insert(
            key,
            Entry {
                size,
                revision,
                touched,
            },
        );
        if valid {
            let file = OpenOptions::new()
                .write(true)
                .open(&path)
                .map_err(io_failure)?;
            file.set_modified(touched).map_err(io_failure)?;
            file.sync_all().map_err(io_failure)?;
        }
        sync_dir(dir).map_err(io_failure)?;
        Ok(!valid)
    }
    pub(super) fn page(&self, after: &str) -> Result<String, StatusCode> {
        let index = self
            .index
            .lock()
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        let mut page = String::new();
        for (key, entry) in index
            .entries
            .range::<str, _>((Excluded(after), Unbounded))
            .take(128)
        {
            page.push_str(&format!("{} {}\n", key, entry.revision));
        }
        Ok(page)
    }
    pub(super) fn collect(
        &self,
        state: &NodeState,
        kind: ObjectKind,
        digest: &str,
        rev: &str,
    ) -> StatusCode {
        let Ok(mut index) = self.index.lock() else {
            return StatusCode::SERVICE_UNAVAILABLE;
        };
        let key = key(kind, digest);
        let Some(entry) = index.entries.get(&key) else {
            return StatusCode::NOT_FOUND;
        };
        if entry.revision != rev
            || !entry
                .touched
                .elapsed()
                .is_ok_and(|age| age >= self.retention)
        {
            return StatusCode::PRECONDITION_FAILED;
        }
        let path = state.object_path(kind, digest);
        if let Err(e) = fs::remove_file(&path)
            && e.kind() != io::ErrorKind::NotFound
        {
            return StatusCode::SERVICE_UNAVAILABLE;
        }
        if sync_dir(path.parent().expect("object directory")).is_err() {
            return StatusCode::SERVICE_UNAVAILABLE;
        }
        let removed = index.entries.remove(&key).expect("entry under lock");
        index.bytes -= removed.size;
        StatusCode::NO_CONTENT
    }
}
