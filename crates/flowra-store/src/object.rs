//! Content-addressed immutable object contract.
//!
//! Every object is keyed by the lowercase SHA-256 of its exact bytes and
//! tagged with [`OBJECT_SCHEMA_VERSION`] in both the key layout and object
//! metadata. Writes never replace an existing key: a duplicate write of the
//! same content is idempotent (`AlreadyPresent`), while an existing object
//! that does not verify as the requested content is a conflict or corruption.

use std::fmt;

use async_trait::async_trait;
use sha2::{Digest, Sha256};

use crate::error::StoreError;

/// Schema version of the object key layout and object metadata.
///
/// A future incompatible layout must use a new version; readers must reject
/// objects or paths that advertise a newer schema instead of guessing.
pub const OBJECT_SCHEMA_VERSION: u16 = 1;
pub const SHA256_HEX_LEN: usize = 64;
const MAX_PREFIX_BYTES: usize = 128;

/// Logical object classes stored in the shared object store.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum ObjectKind {
    PluginPackage,
    Snapshot,
    LogShard,
    Checkpoint,
}

impl ObjectKind {
    pub const ALL: [ObjectKind; 4] = [
        ObjectKind::PluginPackage,
        ObjectKind::Snapshot,
        ObjectKind::LogShard,
        ObjectKind::Checkpoint,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            ObjectKind::PluginPackage => "plugin-package",
            ObjectKind::Snapshot => "snapshot",
            ObjectKind::LogShard => "log-shard",
            ObjectKind::Checkpoint => "checkpoint",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "plugin-package" => Some(ObjectKind::PluginPackage),
            "snapshot" => Some(ObjectKind::Snapshot),
            "log-shard" => Some(ObjectKind::LogShard),
            "checkpoint" => Some(ObjectKind::Checkpoint),
            _ => None,
        }
    }
}

impl fmt::Display for ObjectKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Metadata returned by a verified lookup or write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectInfo {
    pub kind: ObjectKind,
    pub digest: String,
    pub size: u64,
    pub schema_version: u16,
}

/// Result of a conditional immutable write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PutStatus {
    /// The object was newly created by this request.
    Created,
    /// The exact object already existed and was verified; nothing changed.
    AlreadyPresent,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PutOutcome {
    pub info: ObjectInfo,
    pub status: PutStatus,
}

/// Shared immutable object storage.
///
/// Implementations must guarantee:
/// * `put` stores the bytes at a key derived from their SHA-256, never
///   silently overwrites a conflicting object, and returns `AlreadyPresent`
///   only after verifying the existing object.
/// * `get` recomputes the checksum and validates the schema/kind/digest
///   metadata before returning bytes.
/// * `head` returns `Ok(None)` only when the object does not exist; it still
///   validates that an existing object's metadata is internally consistent.
#[async_trait]
pub trait ObjectStore: Send + Sync {
    async fn put(&self, kind: ObjectKind, bytes: &[u8]) -> Result<PutOutcome, StoreError>;
    async fn get(&self, kind: ObjectKind, digest: &str) -> Result<Vec<u8>, StoreError>;
    async fn head(&self, kind: ObjectKind, digest: &str) -> Result<Option<ObjectInfo>, StoreError>;
}

#[async_trait]
impl<T: ObjectStore + ?Sized> ObjectStore for std::sync::Arc<T> {
    async fn put(&self, kind: ObjectKind, bytes: &[u8]) -> Result<PutOutcome, StoreError> {
        (**self).put(kind, bytes).await
    }

    async fn get(&self, kind: ObjectKind, digest: &str) -> Result<Vec<u8>, StoreError> {
        (**self).get(kind, digest).await
    }

    async fn head(&self, kind: ObjectKind, digest: &str) -> Result<Option<ObjectInfo>, StoreError> {
        (**self).head(kind, digest).await
    }
}

/// Lowercase hexadecimal SHA-256 of `bytes`.
pub fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// Validate a lowercase 64-character SHA-256 hex digest.
pub fn validate_digest(digest: &str) -> Result<(), StoreError> {
    if digest.len() != SHA256_HEX_LEN {
        return Err(StoreError::InvalidInput(format!(
            "digest must be {SHA256_HEX_LEN} lowercase hex characters"
        )));
    }
    if !digest
        .bytes()
        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(StoreError::InvalidInput(
            "digest must be lowercase hexadecimal".to_string(),
        ));
    }
    Ok(())
}

/// Canonical SHA-256 over JSON with object keys sorted recursively and no
/// insignificant whitespace.
pub fn canonical_json_sha256_hex(value: &serde_json::Value) -> Result<String, StoreError> {
    let mut canonical = String::new();
    write_canonical_json(value, &mut canonical)?;
    Ok(sha256_hex(canonical.as_bytes()))
}

fn write_canonical_json(value: &serde_json::Value, out: &mut String) -> Result<(), StoreError> {
    match value {
        serde_json::Value::Null => out.push_str("null"),
        serde_json::Value::Bool(value) => out.push_str(if *value { "true" } else { "false" }),
        serde_json::Value::Number(number) => out.push_str(&number.to_string()),
        serde_json::Value::String(string) => {
            out.push_str(&serde_json::to_string(string).map_err(|_| {
                StoreError::InvalidInput("JSON string cannot be serialized".to_string())
            })?);
        }
        serde_json::Value::Array(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                write_canonical_json(item, out)?;
            }
            out.push(']');
        }
        serde_json::Value::Object(entries) => {
            let mut sorted: Vec<(&String, &serde_json::Value)> = entries.iter().collect();
            sorted.sort_by(|left, right| left.0.cmp(right.0));
            out.push('{');
            for (index, (key, item)) in sorted.into_iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                out.push_str(&serde_json::to_string(key).map_err(|_| {
                    StoreError::InvalidInput("JSON key cannot be serialized".to_string())
                })?);
                out.push(':');
                write_canonical_json(item, out)?;
            }
            out.push('}');
        }
    }
    Ok(())
}

/// Validate an optional key prefix: slash-separated `[A-Za-z0-9._-]`
/// segments, no empty, `.` or `..` segments, bounded length.
pub fn validate_prefix(prefix: &str) -> Result<(), StoreError> {
    if prefix.is_empty() || prefix.len() > MAX_PREFIX_BYTES {
        return Err(StoreError::Config(format!(
            "prefix must be 1..={MAX_PREFIX_BYTES} bytes"
        )));
    }
    if prefix.starts_with('/') || prefix.ends_with('/') {
        return Err(StoreError::Config(
            "prefix must not start or end with '/'".to_string(),
        ));
    }
    for segment in prefix.split('/') {
        if segment.is_empty() || segment == "." || segment == ".." {
            return Err(StoreError::Config(
                "prefix contains an empty or relative segment".to_string(),
            ));
        }
        if !segment
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
        {
            return Err(StoreError::Config(
                "prefix contains characters outside [A-Za-z0-9._-] and '/'".to_string(),
            ));
        }
    }
    Ok(())
}

/// Object key: `[prefix/]flowra/objects/v<schema>/<kind>/<digest>`.
pub fn object_key(
    prefix: Option<&str>,
    kind: ObjectKind,
    digest: &str,
) -> Result<String, StoreError> {
    validate_digest(digest)?;
    let suffix = format!(
        "flowra/objects/v{OBJECT_SCHEMA_VERSION}/{}/{}",
        kind.as_str(),
        digest
    );
    match prefix {
        Some(prefix) => {
            validate_prefix(prefix)?;
            Ok(format!("{prefix}/{suffix}"))
        }
        None => Ok(suffix),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn digest_validation_is_strict() {
        let digest = sha256_hex(b"hello");
        assert_eq!(
            digest,
            "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
        );
        assert!(validate_digest(&digest).is_ok());
        assert!(matches!(
            validate_digest(&digest.to_uppercase()),
            Err(StoreError::InvalidInput(_))
        ));
        assert!(matches!(
            validate_digest(&digest[..63]),
            Err(StoreError::InvalidInput(_))
        ));
        assert!(matches!(
            validate_digest(&"g".repeat(64)),
            Err(StoreError::InvalidInput(_))
        ));
    }

    #[test]
    fn object_keys_are_versioned_by_kind_and_digest() {
        let digest = sha256_hex(b"snapshot");
        for kind in ObjectKind::ALL {
            let key = object_key(None, kind, &digest).unwrap();
            assert_eq!(
                key,
                format!("flowra/objects/v1/{}/{}", kind.as_str(), digest)
            );
            assert_eq!(ObjectKind::parse(kind.as_str()), Some(kind));
        }
        let prefixed =
            object_key(Some("tenant-a/cluster-1"), ObjectKind::LogShard, &digest).unwrap();
        assert_eq!(
            prefixed,
            format!("tenant-a/cluster-1/flowra/objects/v1/log-shard/{digest}")
        );
        for bad in [
            "", "/a", "a/", "a//b", "a/../b", "a/./b", "a b", "a?b", "a\\b",
        ] {
            assert!(
                matches!(
                    object_key(Some(bad), ObjectKind::Snapshot, &digest),
                    Err(StoreError::Config(_))
                ),
                "prefix {bad:?} must be rejected"
            );
        }
    }

    #[test]
    fn canonical_json_is_order_independent_but_value_sensitive() {
        let left = json!({"b": [2, 1, {"z": true, "a": null}], "a": "x"});
        let right = json!({"a": "x", "b": [2, 1, {"a": null, "z": true}]});
        let different = json!({"a": "x", "b": [2, 1, {"a": null, "z": false}]});
        let left_digest = canonical_json_sha256_hex(&left).unwrap();
        assert_eq!(left_digest, canonical_json_sha256_hex(&right).unwrap());
        assert_ne!(left_digest, canonical_json_sha256_hex(&different).unwrap());
        let mut canonical = String::new();
        write_canonical_json(&left, &mut canonical).unwrap();
        assert_eq!(canonical, r#"{"a":"x","b":[2,1,{"a":null,"z":true}]}"#);
    }
}
