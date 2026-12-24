//! Bounded, rebuildable local disk cache in front of an authoritative
//! [`ObjectStore`].
//!
//! Every cached file is re-verified by SHA-256 before use. A missing,
//! truncated or corrupted cache entry is discarded and fetched again from
//! the shared store, so clearing local disk never loses committed data.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use tokio::fs;
use tokio::sync::Mutex;

use crate::error::StoreError;
use crate::object::{
    ObjectInfo, ObjectKind, ObjectStore, PutOutcome, PutStatus, sha256_hex, validate_digest,
};

#[derive(Debug, Clone)]
pub struct CacheConfig {
    pub directory: PathBuf,
    pub max_bytes: u64,
}

pub struct CachedObjectStore<B: ObjectStore> {
    inner: B,
    directory: PathBuf,
    max_bytes: u64,
    lock: Mutex<()>,
    temp_counter: AtomicU64,
}

impl<B: ObjectStore> CachedObjectStore<B> {
    pub async fn new(inner: B, config: CacheConfig) -> Result<Self, StoreError> {
        if config.max_bytes == 0 || config.directory.as_os_str().is_empty() {
            return Err(StoreError::Config(
                "cache requires a non-empty directory and positive max_bytes".to_string(),
            ));
        }
        fs::create_dir_all(&config.directory)
            .await
            .map_err(|error| {
                StoreError::Config(format!("cannot create cache directory: {error}"))
            })?;
        Ok(Self {
            inner,
            directory: config.directory,
            max_bytes: config.max_bytes,
            lock: Mutex::new(()),
            temp_counter: AtomicU64::new(1),
        })
    }

    pub fn inner(&self) -> &B {
        &self.inner
    }

    pub fn directory(&self) -> &Path {
        &self.directory
    }

    pub fn max_bytes(&self) -> u64 {
        self.max_bytes
    }

    fn entry_path(&self, kind: ObjectKind, digest: &str) -> PathBuf {
        self.directory.join(kind.as_str()).join(digest)
    }

    async fn read_entry(&self, kind: ObjectKind, digest: &str) -> Option<Vec<u8>> {
        let path = self.entry_path(kind, digest);
        match fs::read(&path).await {
            Ok(bytes) if bytes.len() as u64 <= self.max_bytes && sha256_hex(&bytes) == digest => {
                Some(bytes)
            }
            Ok(_) | Err(_) => {
                // A corrupted or oversized cache entry is never returned as
                // data; remove it so the fetch can repopulate the cache.
                let _ = fs::remove_file(&path).await;
                None
            }
        }
    }

    async fn write_entry(&self, kind: ObjectKind, digest: &str, bytes: &[u8]) {
        if bytes.len() as u64 > self.max_bytes {
            return;
        }
        let _guard = self.lock.lock().await;
        let path = self.entry_path(kind, digest);
        if let Some(parent) = path.parent()
            && fs::create_dir_all(parent).await.is_err()
        {
            return;
        }
        if fs::try_exists(&path).await.unwrap_or(false) {
            // Never trust an existing cache entry without verification; the
            // read path removed corrupt entries already. A concurrent writer
            // racing here produces the same content-addressed bytes.
            return;
        }
        let temp = path.with_file_name(format!(
            ".tmp-{}-{}",
            std::process::id(),
            self.temp_counter.fetch_add(1, Ordering::Relaxed)
        ));
        if fs::write(&temp, bytes).await.is_err() {
            let _ = fs::remove_file(&temp).await;
            return;
        }
        if fs::rename(&temp, &path).await.is_err() {
            let _ = fs::remove_file(&temp).await;
            return;
        }
        self.evict_locked(&path).await;
    }

    async fn evict_locked(&self, keep: &Path) {
        let mut entries: Vec<(PathBuf, u64, std::time::SystemTime)> = Vec::new();
        let mut total = 0u64;
        let mut stack = vec![self.directory.clone()];
        while let Some(directory) = stack.pop() {
            let Ok(mut reader) = fs::read_dir(&directory).await else {
                continue;
            };
            while let Ok(Some(entry)) = reader.next_entry().await {
                let path = entry.path();
                let Ok(file_type) = entry.file_type().await else {
                    continue;
                };
                if file_type.is_dir() {
                    stack.push(path);
                } else if file_type.is_file() {
                    let Ok(metadata) = entry.metadata().await else {
                        continue;
                    };
                    let modified = metadata
                        .modified()
                        .unwrap_or(std::time::SystemTime::UNIX_EPOCH);
                    total = total.saturating_add(metadata.len());
                    entries.push((path, metadata.len(), modified));
                }
            }
        }
        if total <= self.max_bytes {
            return;
        }
        entries.sort_by_key(|(_, _, modified)| *modified);
        for (path, len, _) in entries {
            if total <= self.max_bytes {
                break;
            }
            if path == keep {
                continue;
            }
            if fs::remove_file(&path).await.is_ok() {
                total = total.saturating_sub(len);
            }
        }
    }

    /// Remove all cached files. The shared store remains authoritative.
    pub async fn clear(&self) -> Result<(), StoreError> {
        let _guard = self.lock.lock().await;
        let mut stack = vec![self.directory.clone()];
        while let Some(directory) = stack.pop() {
            let Ok(mut reader) = fs::read_dir(&directory).await else {
                continue;
            };
            while let Ok(Some(entry)) = reader.next_entry().await {
                let path = entry.path();
                let Ok(file_type) = entry.file_type().await else {
                    continue;
                };
                if file_type.is_dir() {
                    stack.push(path);
                } else {
                    let _ = fs::remove_file(&path).await;
                }
            }
        }
        Ok(())
    }

    /// Current sum of cached regular-file sizes (used by tests and metrics).
    pub async fn cached_bytes(&self) -> u64 {
        let mut total = 0u64;
        let mut stack = vec![self.directory.clone()];
        while let Some(directory) = stack.pop() {
            let Ok(mut reader) = fs::read_dir(&directory).await else {
                continue;
            };
            while let Ok(Some(entry)) = reader.next_entry().await {
                let path = entry.path();
                let Ok(file_type) = entry.file_type().await else {
                    continue;
                };
                if file_type.is_dir() {
                    stack.push(path);
                } else if let Ok(metadata) = entry.metadata().await {
                    total = total.saturating_add(metadata.len());
                }
            }
        }
        total
    }
}

#[async_trait]
impl<B: ObjectStore> ObjectStore for CachedObjectStore<B> {
    async fn put(&self, kind: ObjectKind, bytes: &[u8]) -> Result<PutOutcome, StoreError> {
        let outcome = self.inner.put(kind, bytes).await?;
        if outcome.status == PutStatus::Created || outcome.status == PutStatus::AlreadyPresent {
            self.write_entry(kind, &outcome.info.digest, bytes).await;
        }
        Ok(outcome)
    }

    async fn get(&self, kind: ObjectKind, digest: &str) -> Result<Vec<u8>, StoreError> {
        validate_digest(digest)?;
        if let Some(bytes) = self.read_entry(kind, digest).await {
            return Ok(bytes);
        }
        let bytes = self.inner.get(kind, digest).await?;
        if sha256_hex(&bytes) != digest {
            return Err(StoreError::Corrupt(format!(
                "shared store returned {kind} object {digest} with a mismatched digest"
            )));
        }
        self.write_entry(kind, digest, &bytes).await;
        Ok(bytes)
    }

    async fn head(&self, kind: ObjectKind, digest: &str) -> Result<Option<ObjectInfo>, StoreError> {
        self.inner.head(kind, digest).await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex as StdMutex;

    use super::*;

    #[derive(Default)]
    struct MemoryStore {
        objects: StdMutex<std::collections::BTreeMap<(ObjectKind, String), Vec<u8>>>,
        gets: AtomicU64,
    }

    #[async_trait]
    impl ObjectStore for MemoryStore {
        async fn put(&self, kind: ObjectKind, bytes: &[u8]) -> Result<PutOutcome, StoreError> {
            let digest = sha256_hex(bytes);
            let mut objects = self.objects.lock().unwrap();
            let key = (kind, digest.clone());
            let status = if let Some(existing) = objects.get(&key) {
                if existing != bytes {
                    return Err(StoreError::Conflict("different bytes".to_string()));
                }
                PutStatus::AlreadyPresent
            } else {
                objects.insert(key, bytes.to_vec());
                PutStatus::Created
            };
            Ok(PutOutcome {
                info: ObjectInfo {
                    kind,
                    digest,
                    size: bytes.len() as u64,
                    schema_version: crate::object::OBJECT_SCHEMA_VERSION,
                },
                status,
            })
        }

        async fn get(&self, kind: ObjectKind, digest: &str) -> Result<Vec<u8>, StoreError> {
            self.gets.fetch_add(1, Ordering::Relaxed);
            self.objects
                .lock()
                .unwrap()
                .get(&(kind, digest.to_string()))
                .cloned()
                .ok_or_else(|| StoreError::NotFound("missing".to_string()))
        }

        async fn head(
            &self,
            kind: ObjectKind,
            digest: &str,
        ) -> Result<Option<ObjectInfo>, StoreError> {
            Ok(self
                .objects
                .lock()
                .unwrap()
                .get(&(kind, digest.to_string()))
                .map(|bytes| ObjectInfo {
                    kind,
                    digest: digest.to_string(),
                    size: bytes.len() as u64,
                    schema_version: crate::object::OBJECT_SCHEMA_VERSION,
                }))
        }
    }

    #[tokio::test]
    async fn cache_survives_clear_and_repairs_corruption() {
        let temp = tempfile::tempdir().unwrap();
        let cache = CachedObjectStore::new(
            MemoryStore::default(),
            CacheConfig {
                directory: temp.path().to_path_buf(),
                max_bytes: 1024 * 1024,
            },
        )
        .await
        .unwrap();
        let payload = b"snapshot bytes";
        let outcome = cache.put(ObjectKind::Snapshot, payload).await.unwrap();
        let digest = outcome.info.digest.clone();
        assert_eq!(
            cache.get(ObjectKind::Snapshot, &digest).await.unwrap(),
            payload
        );
        assert_eq!(cache.inner().gets.load(Ordering::Relaxed), 0);

        // Clearing the local cache is safe: the shared store refills it.
        cache.clear().await.unwrap();
        assert_eq!(cache.cached_bytes().await, 0);
        assert_eq!(
            cache.get(ObjectKind::Snapshot, &digest).await.unwrap(),
            payload
        );
        assert_eq!(cache.inner().gets.load(Ordering::Relaxed), 1);

        // A corrupted cache entry is rejected, removed, and refetched.
        let entry = cache.entry_path(ObjectKind::Snapshot, &digest);
        fs::write(&entry, b"tampered").await.unwrap();
        assert_eq!(
            cache.get(ObjectKind::Snapshot, &digest).await.unwrap(),
            payload
        );
        assert_eq!(cache.inner().gets.load(Ordering::Relaxed), 2);
        assert_eq!(fs::read(&entry).await.unwrap(), payload);
    }

    #[tokio::test]
    async fn cache_evicts_oldest_entries_to_stay_bounded() {
        let temp = tempfile::tempdir().unwrap();
        let cache = CachedObjectStore::new(
            MemoryStore::default(),
            CacheConfig {
                directory: temp.path().to_path_buf(),
                max_bytes: 140,
            },
        )
        .await
        .unwrap();
        let first = b"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let second = b"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        let third = b"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
        let d1 = cache
            .put(ObjectKind::LogShard, first)
            .await
            .unwrap()
            .info
            .digest;
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        let d2 = cache
            .put(ObjectKind::LogShard, second)
            .await
            .unwrap()
            .info
            .digest;
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        let d3 = cache
            .put(ObjectKind::LogShard, third)
            .await
            .unwrap()
            .info
            .digest;
        let cached = cache.cached_bytes().await;
        assert!(cached <= 140, "cache grew to {cached}");
        // Each entry exceeds half the budget, so only the newest survives.
        assert!(!cache.entry_path(ObjectKind::LogShard, &d1).exists());
        assert!(!cache.entry_path(ObjectKind::LogShard, &d2).exists());
        assert!(cache.entry_path(ObjectKind::LogShard, &d3).exists());
        // A cache miss is fetched from the shared store and written back;
        // the write evicts the previous entry to stay within budget.
        let gets_before = cache.inner().gets.load(Ordering::Relaxed);
        assert_eq!(cache.get(ObjectKind::LogShard, &d1).await.unwrap(), first);
        assert_eq!(cache.inner().gets.load(Ordering::Relaxed), gets_before + 1);
        assert!(cache.entry_path(ObjectKind::LogShard, &d1).exists());
        assert!(!cache.entry_path(ObjectKind::LogShard, &d3).exists());
        assert_eq!(cache.get(ObjectKind::LogShard, &d2).await.unwrap(), second);
        assert_eq!(cache.inner().gets.load(Ordering::Relaxed), gets_before + 2);
        assert!(cache.cached_bytes().await <= 140);
    }
}
