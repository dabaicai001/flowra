//! Encrypted secret vault for production credentials.
//!
//! Secrets never appear in configuration files or process arguments. The
//! vault file contains AES-256-GCM ciphertext; the key is supplied from an
//! external key file (or secret manager) and is never written into the vault.
//! Entries support a bounded overlap window during rotation: `rotate` keeps
//! the previous value readable through `current_and_previous` until an
//! operator calls `finalize`.

use aes_gcm::aead::{Aead, KeyInit, Payload as AeadPayload};
use aes_gcm::{Aes256Gcm, Nonce};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};
use zeroize::{Zeroize, Zeroizing};

const FORMAT_VERSION: u32 = 1;
const ALGORITHM: &str = "aes-256-gcm";
const AAD: &[u8] = b"flowra-secret-vault@1";
const MAX_VAULT_BYTES: u64 = 4 * 1024 * 1024;
const MAX_KEY_FILE_BYTES: u64 = 4096;
const MAX_SECRETS: usize = 256;
const MAX_SECRET_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VaultError {
    InvalidArgument(String),
    Io(String),
    Corrupt(String),
    Authentication,
    NotFound(String),
    Conflict(String),
}

impl fmt::Display for VaultError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidArgument(reason) => write!(f, "invalid argument: {reason}"),
            Self::Io(reason) => write!(f, "vault I/O error: {reason}"),
            Self::Corrupt(reason) => write!(f, "vault is corrupt: {reason}"),
            Self::Authentication => write!(f, "vault authentication failed"),
            Self::NotFound(name) => write!(f, "secret '{name}' was not found"),
            Self::Conflict(reason) => write!(f, "vault conflict: {reason}"),
        }
    }
}

impl std::error::Error for VaultError {}

pub type Result<T> = std::result::Result<T, VaultError>;

pub struct SecretValue(Zeroizing<Vec<u8>>);

impl SecretValue {
    pub fn new(bytes: Vec<u8>) -> Self {
        Self(Zeroizing::new(bytes))
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    pub fn into_bytes(self) -> Vec<u8> {
        self.0.to_vec()
    }

    pub fn as_str(&self) -> std::result::Result<&str, VaultError> {
        std::str::from_utf8(&self.0)
            .map_err(|_| VaultError::InvalidArgument("secret is not UTF-8".into()))
    }
}

impl fmt::Debug for SecretValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SecretValue(<redacted>)")
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SecretMetadata {
    pub name: String,
    pub version: u64,
    pub updated_at_ms: u64,
    pub bytes: usize,
    pub previous_available: bool,
}

#[derive(Serialize, Deserialize)]
struct StoredEntry {
    value: String,
    #[serde(default)]
    previous: Option<String>,
    version: u64,
    updated_at_ms: u64,
}

impl Drop for StoredEntry {
    fn drop(&mut self) {
        self.value.zeroize();
        if let Some(previous) = &mut self.previous {
            previous.zeroize();
        }
    }
}

#[derive(Serialize, Deserialize, Default)]
struct StoredPayload {
    secrets: BTreeMap<String, StoredEntry>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Envelope {
    format_version: u32,
    algorithm: String,
    nonce: String,
    ciphertext: String,
}

pub struct SecretVault {
    path: PathBuf,
    key: Zeroizing<[u8; 32]>,
    payload: StoredPayload,
}

impl fmt::Debug for SecretVault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SecretVault")
            .field("path", &self.path)
            .field("entries", &self.payload.secrets.len())
            .field("key", &"<redacted>")
            .finish()
    }
}

impl SecretVault {
    pub fn create(path: &Path, key: &[u8; 32]) -> Result<Self> {
        if fs::symlink_metadata(path).is_ok() {
            return Err(VaultError::Conflict("vault file already exists".into()));
        }
        let vault = Self {
            path: path.to_owned(),
            key: Zeroizing::new(*key),
            payload: StoredPayload::default(),
        };
        vault.save()?;
        Ok(vault)
    }

    pub fn open(path: &Path, key: &[u8; 32]) -> Result<Self> {
        let metadata = fs::symlink_metadata(path)
            .map_err(|_| VaultError::Io("cannot open vault file".into()))?;
        if metadata.file_type().is_symlink() || !metadata.is_file() {
            return Err(VaultError::InvalidArgument(
                "vault must be a regular file".into(),
            ));
        }
        if metadata.len() > MAX_VAULT_BYTES {
            return Err(VaultError::Corrupt("vault exceeds size limit".into()));
        }
        let bytes = fs::read(path).map_err(|_| VaultError::Io("cannot read vault".into()))?;
        if bytes.len() as u64 > MAX_VAULT_BYTES {
            return Err(VaultError::Corrupt("vault exceeds size limit".into()));
        }
        let vault = Self {
            path: path.to_owned(),
            key: Zeroizing::new(*key),
            payload: StoredPayload::default(),
        };
        let payload = vault.decrypt(&bytes)?;
        validate_payload(&payload)?;
        Ok(Self { payload, ..vault })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn get(&self, name: &str) -> Result<SecretValue> {
        let entry = self
            .payload
            .secrets
            .get(name)
            .ok_or_else(|| VaultError::NotFound(name.to_owned()))?;
        decode_secret(&entry.value)
    }

    /// Return the current value and, during a rotation overlap window, the
    /// previous value. Callers must not log either value.
    pub fn current_and_previous(&self, name: &str) -> Result<(SecretValue, Option<SecretValue>)> {
        let entry = self
            .payload
            .secrets
            .get(name)
            .ok_or_else(|| VaultError::NotFound(name.to_owned()))?;
        let current = decode_secret(&entry.value)?;
        let previous = entry.previous.as_deref().map(decode_secret).transpose()?;
        Ok((current, previous))
    }

    pub fn set(&mut self, name: &str, value: &[u8]) -> Result<SecretMetadata> {
        validate_name(name)?;
        validate_value(value)?;
        if !self.payload.secrets.contains_key(name) && self.payload.secrets.len() >= MAX_SECRETS {
            return Err(VaultError::InvalidArgument(
                "vault secret count limit reached".into(),
            ));
        }
        let version = self
            .payload
            .secrets
            .get(name)
            .map_or(1, |entry| entry.version.saturating_add(1));
        self.payload.secrets.insert(
            name.to_owned(),
            StoredEntry {
                value: STANDARD.encode(value),
                previous: None,
                version,
                updated_at_ms: now_ms(),
            },
        );
        self.save()?;
        self.metadata(name)
    }

    /// Replace an existing secret while keeping the previous value available
    /// for an explicit grace period. Call `finalize` to close the window.
    pub fn rotate(&mut self, name: &str, value: &[u8]) -> Result<SecretMetadata> {
        validate_name(name)?;
        validate_value(value)?;
        let Some(entry) = self.payload.secrets.get_mut(name) else {
            return Err(VaultError::NotFound(name.to_owned()));
        };
        entry.previous = Some(entry.value.clone());
        entry.value.zeroize();
        entry.value = STANDARD.encode(value);
        entry.version = entry.version.saturating_add(1);
        entry.updated_at_ms = now_ms();
        self.save()?;
        self.metadata(name)
    }

    /// Close a rotation grace window; the previous value is removed.
    pub fn finalize(&mut self, name: &str) -> Result<SecretMetadata> {
        let entry = self
            .payload
            .secrets
            .get_mut(name)
            .ok_or_else(|| VaultError::NotFound(name.to_owned()))?;
        if let Some(previous) = entry.previous.take() {
            drop(Zeroizing::new(previous));
        }
        entry.updated_at_ms = now_ms();
        self.save()?;
        self.metadata(name)
    }

    pub fn remove(&mut self, name: &str) -> Result<()> {
        if self.payload.secrets.remove(name).is_none() {
            return Err(VaultError::NotFound(name.to_owned()));
        }
        self.save()
    }

    pub fn list(&self) -> Vec<SecretMetadata> {
        self.payload
            .secrets
            .iter()
            .map(|(name, entry)| SecretMetadata {
                name: name.clone(),
                version: entry.version,
                updated_at_ms: entry.updated_at_ms,
                bytes: STANDARD.decode(&entry.value).map_or(0, |v| v.len()),
                previous_available: entry.previous.is_some(),
            })
            .collect()
    }

    /// Re-encrypt the complete vault under a new master key. The old key is
    /// no longer accepted after the atomic save completes.
    pub fn rekey(&mut self, new_key: &[u8; 32]) -> Result<()> {
        let old = std::mem::replace(&mut self.key, Zeroizing::new(*new_key));
        if let Err(error) = self.save() {
            self.key = old;
            return Err(error);
        }
        drop(old);
        Ok(())
    }

    fn metadata(&self, name: &str) -> Result<SecretMetadata> {
        let entry = self
            .payload
            .secrets
            .get(name)
            .ok_or_else(|| VaultError::NotFound(name.to_owned()))?;
        let bytes = STANDARD
            .decode(&entry.value)
            .map_err(|_| VaultError::Corrupt("stored secret is not base64".into()))?
            .len();
        Ok(SecretMetadata {
            name: name.to_owned(),
            version: entry.version,
            updated_at_ms: entry.updated_at_ms,
            bytes,
            previous_available: entry.previous.is_some(),
        })
    }

    fn save(&self) -> Result<()> {
        let plaintext = Zeroizing::new(
            serde_json::to_vec(&self.payload)
                .map_err(|_| VaultError::Io("cannot encode vault".into()))?,
        );
        let mut nonce = [0u8; 12];
        getrandom::fill(&mut nonce).map_err(|_| VaultError::Io("randomness unavailable".into()))?;
        let cipher = Aes256Gcm::new_from_slice(self.key.as_ref())
            .map_err(|_| VaultError::InvalidArgument("invalid vault key".into()))?;
        let ciphertext = cipher
            .encrypt(
                &Nonce::from(nonce),
                AeadPayload {
                    msg: plaintext.as_slice(),
                    aad: AAD,
                },
            )
            .map_err(|_| VaultError::Io("cannot encrypt vault".into()))?;
        let envelope = Envelope {
            format_version: FORMAT_VERSION,
            algorithm: ALGORITHM.into(),
            nonce: STANDARD.encode(nonce),
            ciphertext: STANDARD.encode(ciphertext),
        };
        let bytes = serde_json::to_vec(&envelope)
            .map_err(|_| VaultError::Io("cannot encode vault envelope".into()))?;
        atomic_write_private(&self.path, &bytes, true)
    }

    fn decrypt(&self, bytes: &[u8]) -> Result<StoredPayload> {
        let envelope: Envelope = serde_json::from_slice(bytes)
            .map_err(|_| VaultError::Corrupt("invalid vault envelope".into()))?;
        if envelope.format_version != FORMAT_VERSION || envelope.algorithm != ALGORITHM {
            return Err(VaultError::Corrupt(
                "unsupported vault format or algorithm".into(),
            ));
        }
        let nonce = STANDARD
            .decode(&envelope.nonce)
            .map_err(|_| VaultError::Corrupt("invalid vault nonce".into()))?;
        if nonce.len() != 12 {
            return Err(VaultError::Corrupt("invalid vault nonce length".into()));
        }
        let ciphertext = STANDARD
            .decode(&envelope.ciphertext)
            .map_err(|_| VaultError::Corrupt("invalid vault ciphertext".into()))?;
        let cipher = Aes256Gcm::new_from_slice(self.key.as_ref())
            .map_err(|_| VaultError::InvalidArgument("invalid vault key".into()))?;
        let nonce_value = Nonce::try_from(nonce.as_slice())
            .map_err(|_| VaultError::Corrupt("invalid vault nonce length".into()))?;
        let plaintext = cipher
            .decrypt(
                &nonce_value,
                AeadPayload {
                    msg: ciphertext.as_slice(),
                    aad: AAD,
                },
            )
            .map_err(|_| VaultError::Authentication)?;
        let plaintext = Zeroizing::new(plaintext);
        serde_json::from_slice(&plaintext)
            .map_err(|_| VaultError::Corrupt("invalid vault payload".into()))
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn validate_name(name: &str) -> Result<()> {
    if !(1..=64).contains(&name.len())
        || name.starts_with('-')
        || name.ends_with('-')
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(VaultError::InvalidArgument(
            "secret name must be 1..=64 ASCII identifier characters".into(),
        ));
    }
    Ok(())
}

fn validate_value(value: &[u8]) -> Result<()> {
    if value.is_empty() || value.len() > MAX_SECRET_BYTES {
        return Err(VaultError::InvalidArgument(
            "secret value must be 1..=65536 bytes".into(),
        ));
    }
    Ok(())
}

fn decode_secret(encoded: &str) -> Result<SecretValue> {
    let bytes = STANDARD
        .decode(encoded)
        .map_err(|_| VaultError::Corrupt("stored secret is not base64".into()))?;
    if bytes.is_empty() || bytes.len() > MAX_SECRET_BYTES {
        return Err(VaultError::Corrupt("stored secret size is invalid".into()));
    }
    Ok(SecretValue::new(bytes))
}

fn validate_payload(payload: &StoredPayload) -> Result<()> {
    if payload.secrets.len() > MAX_SECRETS {
        return Err(VaultError::Corrupt("too many stored secrets".into()));
    }
    for (name, entry) in &payload.secrets {
        validate_name(name)
            .map_err(|_| VaultError::Corrupt("invalid secret name in vault".into()))?;
        decode_secret(&entry.value)?;
        if let Some(previous) = &entry.previous {
            decode_secret(previous)?;
        }
    }
    Ok(())
}

/// Load a 256-bit master key from an external file. The file must be a
/// regular non-symlink file containing exactly 64 hex characters (or exactly
/// 32 raw bytes). On Unix it must not be accessible by group/other.
pub fn load_key_file(path: &Path) -> Result<Zeroizing<[u8; 32]>> {
    let metadata = fs::symlink_metadata(path)
        .map_err(|_| VaultError::Io("cannot open vault key file".into()))?;
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        return Err(VaultError::InvalidArgument(
            "vault key must be a regular file".into(),
        ));
    }
    if metadata.len() > MAX_KEY_FILE_BYTES {
        return Err(VaultError::InvalidArgument(
            "vault key file is too large".into(),
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if metadata.permissions().mode() & 0o077 != 0 {
            return Err(VaultError::InvalidArgument(
                "vault key file permissions must be 0600".into(),
            ));
        }
    }
    let mut bytes = fs::read(path).map_err(|_| VaultError::Io("cannot read vault key".into()))?;
    while bytes
        .last()
        .is_some_and(|byte| matches!(byte, b'\n' | b'\r'))
    {
        bytes.pop();
    }
    let decoded = if bytes.len() == 64 && bytes.iter().all(u8::is_ascii_hexdigit) {
        let mut key = Zeroizing::new([0u8; 32]);
        for index in 0..32 {
            let high = hex_value(bytes[index * 2]).ok_or(VaultError::InvalidArgument(
                "vault key file has invalid hex".into(),
            ))?;
            let low = hex_value(bytes[index * 2 + 1]).ok_or(VaultError::InvalidArgument(
                "vault key file has invalid hex".into(),
            ))?;
            key[index] = (high << 4) | low;
        }
        Ok(key)
    } else if bytes.len() == 32 {
        let mut key = [0u8; 32];
        key.copy_from_slice(&bytes);
        Ok(Zeroizing::new(key))
    } else {
        Err(VaultError::InvalidArgument(
            "vault key file must contain 64 hex characters or 32 raw bytes".into(),
        ))
    };
    bytes.zeroize();
    decoded
}

/// Generate a new master key file exclusively (`create_new`) with 0600
/// permissions on Unix. Existing files are never overwritten.
pub fn generate_key_file(path: &Path) -> Result<()> {
    let mut key = [0u8; 32];
    getrandom::fill(&mut key).map_err(|_| VaultError::Io("randomness unavailable".into()))?;
    let mut text = String::with_capacity(65);
    for byte in key {
        use std::fmt::Write;
        let _ = write!(&mut text, "{byte:02x}");
    }
    text.push('\n');
    let result = create_private_file(path, text.as_bytes());
    key.zeroize();
    result
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn create_private_file(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options
        .open(path)
        .map_err(|_| VaultError::Conflict("cannot create private key file".into()))?;
    file.write_all(bytes)
        .and_then(|_| file.sync_all())
        .map_err(|_| VaultError::Io("cannot write private key file".into()))
}

pub(crate) fn atomic_write_private(path: &Path, bytes: &[u8], _private: bool) -> Result<()> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    fs::create_dir_all(parent)
        .map_err(|_| VaultError::Io("cannot create vault directory".into()))?;
    let mut suffix = [0u8; 8];
    getrandom::fill(&mut suffix).map_err(|_| VaultError::Io("randomness unavailable".into()))?;
    let temporary = parent.join(format!(
        ".{}.tmp-{:016x}",
        path.file_name().and_then(|n| n.to_str()).unwrap_or("vault"),
        u64::from_be_bytes(suffix)
    ));
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    if _private {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let write_result = (|| -> std::io::Result<()> {
        let mut file = options.open(&temporary)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        fs::rename(&temporary, path)
    })();
    if let Err(error) = write_result {
        let _ = fs::remove_file(&temporary);
        return Err(VaultError::Io(format!(
            "cannot atomically save vault: {error}"
        )));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o600));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key() -> [u8; 32] {
        [7u8; 32]
    }

    #[test]
    fn round_trip_encrypts_values_and_rejects_tampering_and_wrong_key() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vault.json");
        let mut vault = SecretVault::create(&path, &key()).unwrap();
        let metadata = vault.set("db-password", b"super-secret-password").unwrap();
        assert_eq!(metadata.version, 1);
        assert_eq!(
            vault.get("db-password").unwrap().as_bytes(),
            b"super-secret-password"
        );
        let raw = fs::read_to_string(&path).unwrap();
        assert!(!raw.contains("super-secret-password"));
        assert!(!raw.contains("db-password"));

        let reopened = SecretVault::open(&path, &key()).unwrap();
        assert_eq!(reopened.list()[0].name, "db-password");
        assert!(SecretVault::open(&path, &[8u8; 32]).is_err());
        let mut tampered = raw.into_bytes();
        let position = tampered.len() / 2;
        tampered[position] ^= 1;
        fs::write(&path, tampered).unwrap();
        assert!(SecretVault::open(&path, &key()).is_err());
    }

    #[test]
    fn rotation_keeps_previous_only_until_finalize_and_rekey_invalidates_old_key() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vault.json");
        let mut vault = SecretVault::create(&path, &key()).unwrap();
        vault.set("admin-token", b"old-token").unwrap();
        let rotated = vault.rotate("admin-token", b"new-token").unwrap();
        assert_eq!(rotated.version, 2);
        assert!(rotated.previous_available);
        let (current, previous) = vault.current_and_previous("admin-token").unwrap();
        assert_eq!(current.as_bytes(), b"new-token");
        assert_eq!(previous.unwrap().as_bytes(), b"old-token");
        vault.finalize("admin-token").unwrap();
        assert!(!vault.list()[0].previous_available);
        let (_, previous) = vault.current_and_previous("admin-token").unwrap();
        assert!(previous.is_none());

        let new_key = [9u8; 32];
        vault.rekey(&new_key).unwrap();
        assert!(SecretVault::open(&path, &key()).is_err());
        let reopened = SecretVault::open(&path, &new_key).unwrap();
        assert_eq!(
            reopened.get("admin-token").unwrap().as_bytes(),
            b"new-token"
        );
    }

    #[test]
    fn limits_paths_and_key_files_are_enforced() {
        let dir = tempfile::tempdir().unwrap();
        let key_path = dir.path().join("master.key");
        generate_key_file(&key_path).unwrap();
        assert!(generate_key_file(&key_path).is_err());
        let loaded = load_key_file(&key_path).unwrap();
        assert_eq!(loaded.len(), 32);
        let vault_path = dir.path().join("vault.json");
        let mut vault = SecretVault::create(&vault_path, &loaded).unwrap();
        assert!(vault.set("bad name", b"x").is_err());
        assert!(vault.rotate("missing", b"x").is_err());
        assert!(vault.set("empty", b"").is_err());
        assert!(SecretVault::create(&vault_path, &loaded).is_err());
    }
}
