//! File-backed node PKI with issuance, rotation, revocation and CA overlap.
//!
//! The CA key belongs on an offline administration host. Runtime nodes only
//! receive their own leaf certificate/key plus CA/peering trust bundles.
//! Certificates carry a `urn:flowra:node:<role>:<node-id>` SAN URI so the
//! transport can bind the mTLS leaf to the registered role and node ID.

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
    KeyUsagePurpose, PKCS_ECDSA_P384_SHA384, SanType, SerialNumber,
};
use rustls_pki_types::{CertificateDer, PrivatePkcs8KeyDer};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::fs;
use std::io::Write;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use x509_parser::extensions::GeneralName;
use x509_parser::prelude::*;

const MANIFEST_VERSION: u32 = 1;
const MANIFEST_FILE: &str = "pki.json";
const MAX_DNS_NAMES: usize = 32;
const MAX_IP_NAMES: usize = 16;
const MIN_VALIDITY_SECS: u64 = 60;
const MAX_VALIDITY_SECS: u64 = 10 * 365 * 24 * 60 * 60;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum NodeRole {
    Coordinator,
    Worker,
}

impl NodeRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Coordinator => "coordinator",
            Self::Worker => "worker",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PkiError {
    InvalidArgument(String),
    Io(String),
    Corrupt(String),
    Conflict(String),
    NotFound(String),
}

impl fmt::Display for PkiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidArgument(reason) => write!(f, "invalid PKI argument: {reason}"),
            Self::Io(reason) => write!(f, "PKI I/O error: {reason}"),
            Self::Corrupt(reason) => write!(f, "PKI state is corrupt: {reason}"),
            Self::Conflict(reason) => write!(f, "PKI conflict: {reason}"),
            Self::NotFound(name) => write!(f, "PKI entry was not found: {name}"),
        }
    }
}

impl std::error::Error for PkiError {}

pub type Result<T> = std::result::Result<T, PkiError>;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct IssuedCertificate {
    pub node_id: String,
    pub role: NodeRole,
    pub serial: String,
    pub fingerprint: String,
    pub cert_file: String,
    pub key_file: String,
    pub trust_bundle_file: String,
    pub not_before_ms: u64,
    pub not_after_ms: u64,
    pub dns_names: Vec<String>,
    pub ip_addresses: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct NodeRecord {
    pub role: NodeRole,
    pub active: IssuedCertificate,
    #[serde(default)]
    pub retired: Vec<IssuedCertificate>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RevocationRecord {
    pub node_id: String,
    pub serial: String,
    pub revoked_at_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Manifest {
    format_version: u32,
    ca_serial: String,
    #[serde(default)]
    previous_ca_serial: Option<String>,
    nodes: BTreeMap<String, NodeRecord>,
    #[serde(default)]
    revoked: Vec<RevocationRecord>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PkiStatus {
    pub format_version: u32,
    pub ca_serial: String,
    pub previous_ca_serial: Option<String>,
    pub nodes: BTreeMap<String, NodeRecord>,
    pub revoked: Vec<RevocationRecord>,
    pub trust_bundle: String,
}

pub struct PkiStore {
    dir: PathBuf,
    manifest: Manifest,
}

impl fmt::Debug for PkiStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PkiStore")
            .field("dir", &self.dir)
            .field("ca_serial", &self.manifest.ca_serial)
            .field("nodes", &self.manifest.nodes.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl PkiStore {
    /// Create a new PKI directory. Existing files are never overwritten.
    pub fn init(dir: &Path, common_name: &str, validity_secs: u64) -> Result<Self> {
        if common_name.is_empty()
            || common_name.len() > 64
            || !common_name
                .bytes()
                .all(|b| (b.is_ascii_graphic() || b == b' ') && b != b'/' && b != b'\\')
        {
            return Err(PkiError::InvalidArgument(
                "CA common name must be 1..=64 printable ASCII characters".into(),
            ));
        }
        let manifest_path = dir.join(MANIFEST_FILE);
        if fs::symlink_metadata(&manifest_path).is_ok() {
            return Err(PkiError::Conflict(
                "PKI directory is already initialized".into(),
            ));
        }
        fs::create_dir_all(dir.join("nodes"))
            .map_err(|_| PkiError::Io("cannot create PKI directory".into()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(dir, fs::Permissions::from_mode(0o700));
        }
        let (ca_cert, ca_key, ca_serial) = generate_ca(common_name, validity_secs)?;
        write_private(&dir.join("ca.key"), &ca_key)?;
        write_atomic(&dir.join("ca.der"), &ca_cert)?;
        let manifest = Manifest {
            format_version: MANIFEST_VERSION,
            ca_serial,
            previous_ca_serial: None,
            nodes: BTreeMap::new(),
            revoked: Vec::new(),
        };
        let store = Self {
            dir: dir.to_owned(),
            manifest,
        };
        store.write_bundle()?;
        store.save()?;
        Ok(store)
    }

    pub fn open(dir: &Path) -> Result<Self> {
        let path = dir.join(MANIFEST_FILE);
        let bytes = fs::read(&path).map_err(|_| PkiError::Io("cannot read PKI manifest".into()))?;
        if bytes.len() > 1024 * 1024 {
            return Err(PkiError::Corrupt("PKI manifest is too large".into()));
        }
        let manifest: Manifest = serde_json::from_slice(&bytes)
            .map_err(|_| PkiError::Corrupt("PKI manifest is not valid JSON".into()))?;
        if manifest.format_version != MANIFEST_VERSION {
            return Err(PkiError::Corrupt("unsupported PKI manifest version".into()));
        }
        if manifest.nodes.len() > 1024 || manifest.revoked.len() > 4096 {
            return Err(PkiError::Corrupt("PKI manifest exceeds bounds".into()));
        }
        let ca = fs::read(dir.join("ca.der"))
            .map_err(|_| PkiError::Corrupt("PKI CA certificate is missing".into()))?;
        let (_, parsed) = X509Certificate::from_der(&ca)
            .map_err(|_| PkiError::Corrupt("PKI CA certificate is invalid".into()))?;
        if serial_hex(parsed.raw_serial()) != manifest.ca_serial {
            return Err(PkiError::Corrupt(
                "PKI CA certificate does not match manifest".into(),
            ));
        }
        let store = Self {
            dir: dir.to_owned(),
            manifest,
        };
        for record in store.manifest.nodes.values() {
            for cert in std::iter::once(&record.active).chain(record.retired.iter()) {
                let der = store.read_certificate(cert)?;
                let parsed = certificate_identity(&der)?;
                if parsed.node_id != cert.node_id
                    || parsed.role != cert.role
                    || parsed.serial != cert.serial
                {
                    return Err(PkiError::Corrupt(
                        "archived certificate does not match manifest".into(),
                    ));
                }
            }
        }
        Ok(store)
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn status(&self) -> PkiStatus {
        PkiStatus {
            format_version: self.manifest.format_version,
            ca_serial: self.manifest.ca_serial.clone(),
            previous_ca_serial: self.manifest.previous_ca_serial.clone(),
            nodes: self.manifest.nodes.clone(),
            revoked: self.manifest.revoked.clone(),
            trust_bundle: self
                .dir
                .join("ca-bundle.pem")
                .to_string_lossy()
                .into_owned(),
        }
    }

    pub fn node(&self, node_id: &str) -> Result<&NodeRecord> {
        self.manifest
            .nodes
            .get(node_id)
            .ok_or_else(|| PkiError::NotFound(node_id.to_owned()))
    }

    pub fn issue_node(
        &mut self,
        node_id: &str,
        role: NodeRole,
        dns_names: &[String],
        ip_addresses: &[IpAddr],
        validity_secs: u64,
    ) -> Result<IssuedCertificate> {
        validate_validity(validity_secs)?;
        let now = SystemTime::now();
        self.issue_node_at(
            node_id,
            role,
            dns_names,
            ip_addresses,
            now - Duration::from_secs(60),
            now + Duration::from_secs(validity_secs),
        )
    }

    /// Issue a leaf with an explicit validity window (Unix milliseconds).
    /// Used for controlled overlapping windows and deterministic expiry tests.
    pub fn issue_node_with_window(
        &mut self,
        node_id: &str,
        role: NodeRole,
        dns_names: &[String],
        ip_addresses: &[IpAddr],
        not_before_ms: u64,
        not_after_ms: u64,
    ) -> Result<IssuedCertificate> {
        if not_after_ms <= not_before_ms
            || not_after_ms.saturating_sub(not_before_ms) > MAX_VALIDITY_SECS * 1000
        {
            return Err(PkiError::InvalidArgument(
                "invalid certificate validity window".into(),
            ));
        }
        let not_before = UNIX_EPOCH + Duration::from_millis(not_before_ms);
        let not_after = UNIX_EPOCH + Duration::from_millis(not_after_ms);
        self.issue_node_at(
            node_id,
            role,
            dns_names,
            ip_addresses,
            not_before,
            not_after,
        )
    }

    fn issue_node_at(
        &mut self,
        node_id: &str,
        role: NodeRole,
        dns_names: &[String],
        ip_addresses: &[IpAddr],
        not_before: SystemTime,
        not_after: SystemTime,
    ) -> Result<IssuedCertificate> {
        if self.manifest.nodes.contains_key(node_id) {
            return Err(PkiError::Conflict(format!(
                "node '{node_id}' already has a certificate; use rotate-node"
            )));
        }
        if self.manifest.nodes.len() >= 1024 {
            return Err(PkiError::InvalidArgument("node limit reached".into()));
        }
        let issued = self.issue_at(
            node_id,
            role,
            dns_names,
            ip_addresses,
            not_before,
            not_after,
        )?;
        let cert_der = fs::read(
            self.dir
                .join("nodes")
                .join(format!("{node_id}.{}.der", issued.serial)),
        )
        .map_err(|_| PkiError::Io("cannot read newly issued certificate".into()))?;
        let key = fs::read(
            self.dir
                .join("keys")
                .join(format!("{node_id}.{}.key", issued.serial)),
        )
        .map_err(|_| PkiError::Io("cannot read newly issued private key".into()))?;
        write_private(&self.dir.join(&issued.key_file), &key)?;
        write_atomic(&self.dir.join(&issued.cert_file), &cert_der)?;
        self.manifest.nodes.insert(
            node_id.to_owned(),
            NodeRecord {
                role,
                active: issued.clone(),
                retired: Vec::new(),
            },
        );
        self.write_node_bundle(node_id)?;
        self.save()?;
        Ok(issued)
    }

    /// Issue a replacement certificate while retaining the previous
    /// certificate in the peer trust bundle for an overlap window.
    pub fn rotate_node(
        &mut self,
        node_id: &str,
        dns_names: &[String],
        ip_addresses: &[IpAddr],
        validity_secs: u64,
    ) -> Result<IssuedCertificate> {
        let existing = self
            .manifest
            .nodes
            .get(node_id)
            .cloned()
            .ok_or_else(|| PkiError::NotFound(node_id.to_owned()))?;
        let issued = self.issue_without_manifest(
            node_id,
            existing.role,
            dns_names,
            ip_addresses,
            validity_secs,
        )?;
        let mut retired = existing.retired;
        retired.push(existing.active);
        if retired.len() > 16 {
            return Err(PkiError::InvalidArgument(
                "too many retained certificates for one node".into(),
            ));
        }
        self.manifest.nodes.insert(
            node_id.to_owned(),
            NodeRecord {
                role: existing.role,
                active: issued.clone(),
                retired,
            },
        );
        // The active leaf is written only after all immutable archives exist.
        let cert_der = fs::read(
            self.dir
                .join("nodes")
                .join(format!("{node_id}.{}.der", issued.serial)),
        )
        .map_err(|_| PkiError::Io("cannot read newly issued certificate".into()))?;
        let key = fs::read(
            self.dir
                .join("keys")
                .join(format!("{node_id}.{}.key", issued.serial)),
        )
        .map_err(|_| PkiError::Io("cannot read newly issued private key".into()))?;
        write_private(&self.dir.join(&issued.key_file), &key)?;
        write_atomic(&self.dir.join(&issued.cert_file), &cert_der)?;
        self.write_node_bundle(node_id)?;
        self.save()?;
        Ok(issued)
    }

    /// Revoke the active certificate for a node. Use `revoke_serial` to
    /// revoke a retired certificate while keeping a rotated leaf valid.
    pub fn revoke_node(&mut self, node_id: &str) -> Result<RevocationRecord> {
        let record = self
            .manifest
            .nodes
            .get(node_id)
            .cloned()
            .ok_or_else(|| PkiError::NotFound(node_id.to_owned()))?;
        self.revoke_serial(node_id, &record.active.serial)
    }

    pub fn revoke_serial(&mut self, node_id: &str, serial: &str) -> Result<RevocationRecord> {
        let record = self
            .manifest
            .nodes
            .get(node_id)
            .cloned()
            .ok_or_else(|| PkiError::NotFound(node_id.to_owned()))?;
        let serial = normalize_serial(serial)?;
        if record.active.serial != serial
            && !record
                .retired
                .iter()
                .any(|certificate| certificate.serial == serial)
        {
            return Err(PkiError::NotFound(format!("{node_id}@{serial}")));
        }
        if let Some(existing) = self
            .manifest
            .revoked
            .iter()
            .find(|item| item.serial == serial)
        {
            return Ok(existing.clone());
        }
        if self.manifest.revoked.len() >= 4096 {
            return Err(PkiError::InvalidArgument(
                "revocation list limit reached".into(),
            ));
        }
        let revocation = RevocationRecord {
            node_id: node_id.to_owned(),
            serial,
            revoked_at_ms: now_ms(),
        };
        self.manifest.revoked.push(revocation.clone());
        self.write_node_bundle(node_id)?;
        self.save()?;
        Ok(revocation)
    }

    pub fn is_revoked(&self, serial: &str) -> bool {
        self.manifest
            .revoked
            .iter()
            .any(|record| record.serial.eq_ignore_ascii_case(serial))
    }

    pub fn revoked_serials(&self) -> BTreeSet<String> {
        self.manifest
            .revoked
            .iter()
            .map(|record| record.serial.clone())
            .collect()
    }

    /// Rotate the CA. The previous CA certificate remains in the trust bundle
    /// until `retire_previous_ca` is called after all nodes have been rotated.
    pub fn rotate_ca(&mut self, common_name: &str, validity_secs: u64) -> Result<String> {
        let (new_cert, new_key, new_serial) = generate_ca(common_name, validity_secs)?;
        let old_cert = fs::read(self.dir.join("ca.der"))
            .map_err(|_| PkiError::Io("current CA certificate is missing".into()))?;
        let old_key = fs::read(self.dir.join("ca.key"))
            .map_err(|_| PkiError::Io("current CA key is missing".into()))?;
        write_atomic(&self.dir.join("ca.previous.der"), &old_cert)?;
        write_private(&self.dir.join("ca.previous.key"), &old_key)?;
        write_atomic(&self.dir.join("ca.der"), &new_cert)?;
        write_private(&self.dir.join("ca.key"), &new_key)?;
        self.manifest.previous_ca_serial = Some(self.manifest.ca_serial.clone());
        self.manifest.ca_serial = new_serial.clone();
        self.write_bundle()?;
        self.save()?;
        Ok(new_serial)
    }

    /// Remove the previous CA from the trust bundle after the overlap window.
    pub fn retire_previous_ca(&mut self) -> Result<()> {
        if self.manifest.previous_ca_serial.take().is_none() {
            return Err(PkiError::NotFound("previous CA".into()));
        }
        for path in ["ca.previous.der", "ca.previous.key"] {
            let target = self.dir.join(path);
            if fs::symlink_metadata(&target).is_ok() {
                fs::remove_file(&target)
                    .map_err(|_| PkiError::Io("cannot remove retired CA file".into()))?;
            }
        }
        self.write_bundle()?;
        self.save()
    }

    /// Path to the CA bundle containing the current and, during rotation,
    /// previous CA certificates.
    pub fn ca_bundle_path(&self) -> PathBuf {
        self.dir.join("ca-bundle.pem")
    }

    fn issue_without_manifest(
        &self,
        node_id: &str,
        role: NodeRole,
        dns_names: &[String],
        ip_addresses: &[IpAddr],
        validity_secs: u64,
    ) -> Result<IssuedCertificate> {
        validate_validity(validity_secs)?;
        let now = SystemTime::now();
        self.issue_at(
            node_id,
            role,
            dns_names,
            ip_addresses,
            now - Duration::from_secs(60),
            now + Duration::from_secs(validity_secs),
        )
    }

    fn issue_at(
        &self,
        node_id: &str,
        role: NodeRole,
        dns_names: &[String],
        ip_addresses: &[IpAddr],
        not_before: SystemTime,
        not_after: SystemTime,
    ) -> Result<IssuedCertificate> {
        validate_node_id(node_id)?;
        if dns_names.is_empty() && ip_addresses.is_empty() {
            return Err(PkiError::InvalidArgument(
                "leaf certificate needs at least one DNS or IP SAN".into(),
            ));
        }
        if dns_names.len() > MAX_DNS_NAMES || ip_addresses.len() > MAX_IP_NAMES {
            return Err(PkiError::InvalidArgument("too many SAN entries".into()));
        }
        for name in dns_names {
            validate_dns_name(name)?;
        }
        if self.manifest.nodes.len() >= 1024 {
            return Err(PkiError::InvalidArgument("node limit reached".into()));
        }
        let cert_path = self.dir.join("ca.der");
        let key_path = self.dir.join("ca.key");
        let ca_cert =
            fs::read(&cert_path).map_err(|_| PkiError::Io("CA certificate is missing".into()))?;
        let ca_key = fs::read(&key_path).map_err(|_| PkiError::Io("CA key is missing".into()))?;
        let ca_key = KeyPair::from_pkcs8_der_and_sign_algo(
            &PrivatePkcs8KeyDer::from(ca_key.as_slice()),
            &PKCS_ECDSA_P384_SHA384,
        )
        .map_err(|_| PkiError::Corrupt("CA key is invalid".into()))?;
        let issuer = Issuer::from_ca_cert_der(&CertificateDer::from(ca_cert), ca_key)
            .map_err(|_| PkiError::Corrupt("CA certificate and key do not match".into()))?;
        let mut params = CertificateParams::new(dns_names.to_vec())
            .map_err(|_| PkiError::InvalidArgument("invalid DNS SAN".into()))?;
        for ip in ip_addresses {
            params.subject_alt_names.push(SanType::IpAddress(*ip));
        }
        let identity = format!("urn:flowra:node:{}:{node_id}", role.as_str());
        params.subject_alt_names.push(SanType::URI(
            identity
                .as_str()
                .try_into()
                .map_err(|_| PkiError::InvalidArgument("invalid identity URI".into()))?,
        ));
        params
            .distinguished_name
            .push(DnType::CommonName, node_id.to_owned());
        params.is_ca = IsCa::NoCa;
        params.use_authority_key_identifier_extension = true;
        params.key_usages = vec![
            KeyUsagePurpose::DigitalSignature,
            KeyUsagePurpose::KeyEncipherment,
        ];
        params.extended_key_usages = vec![
            ExtendedKeyUsagePurpose::ServerAuth,
            ExtendedKeyUsagePurpose::ClientAuth,
        ];
        let serial_bytes = random_serial();
        params.serial_number = Some(SerialNumber::from_slice(&serial_bytes));
        params.not_before = not_before.into();
        params.not_after = not_after.into();
        let key = KeyPair::generate_for(&PKCS_ECDSA_P384_SHA384)
            .map_err(|_| PkiError::Io("cannot generate node key".into()))?;
        let certificate = params
            .signed_by(&key, &issuer)
            .map_err(|_| PkiError::Io("cannot sign node certificate".into()))?;
        let der = certificate.der().to_vec();
        let serial = serial_hex(parsed_certificate(&der)?.raw_serial());
        let fingerprint = sha256_hex(&der);
        let dns_json: Vec<String> = dns_names.to_vec();
        let ips_json: Vec<String> = ip_addresses.iter().map(ToString::to_string).collect();
        let cert_file = format!("nodes/{node_id}.der");
        let key_file = format!("nodes/{node_id}.key");
        let trust_bundle_file = format!("nodes/{node_id}.trust.pem");
        let archive_dir = self.dir.join("nodes");
        let key_dir = self.dir.join("keys");
        fs::create_dir_all(&archive_dir)
            .and_then(|_| fs::create_dir_all(&key_dir))
            .map_err(|_| PkiError::Io("cannot create PKI node directories".into()))?;
        let archive_cert = archive_dir.join(format!("{node_id}.{serial}.der"));
        write_atomic(&archive_cert, &der)?;
        write_private(
            &key_dir.join(format!("{node_id}.{serial}.key")),
            &key.serialize_der(),
        )?;
        Ok(IssuedCertificate {
            node_id: node_id.to_owned(),
            role,
            serial,
            fingerprint,
            cert_file,
            key_file,
            trust_bundle_file,
            not_before_ms: unix_secs(not_before) * 1000,
            not_after_ms: unix_secs(not_after) * 1000,
            dns_names: dns_json,
            ip_addresses: ips_json,
        })
    }

    fn read_certificate(&self, cert: &IssuedCertificate) -> Result<Vec<u8>> {
        let path = self
            .dir
            .join("nodes")
            .join(format!("{}.{}.der", cert.node_id, cert.serial));
        fs::read(path).map_err(|_| PkiError::Corrupt("archived certificate is missing".into()))
    }

    fn write_node_bundle(&self, node_id: &str) -> Result<()> {
        let record = self
            .manifest
            .nodes
            .get(node_id)
            .ok_or_else(|| PkiError::NotFound(node_id.to_owned()))?;
        let mut bundle = Vec::new();
        for cert in std::iter::once(&record.active).chain(record.retired.iter()) {
            if !self.is_revoked(&cert.serial) && cert.not_after_ms > now_ms() {
                let der = self.read_certificate(cert)?;
                bundle.extend_from_slice(pem("CERTIFICATE", &der).as_bytes());
            }
        }
        write_atomic(&self.dir.join(&record.active.trust_bundle_file), &bundle)
    }

    fn write_bundle(&self) -> Result<()> {
        let mut bundle = fs::read(self.dir.join("ca.der"))
            .map_err(|_| PkiError::Io("CA certificate is missing".into()))?;
        if self.manifest.previous_ca_serial.is_some() {
            let previous = fs::read(self.dir.join("ca.previous.der"))
                .map_err(|_| PkiError::Corrupt("previous CA is missing".into()))?;
            let mut combined = pem("CERTIFICATE", &bundle);
            combined.push_str(&pem("CERTIFICATE", &previous));
            bundle = combined.into_bytes();
        } else {
            bundle = pem("CERTIFICATE", &bundle).into_bytes();
        }
        write_atomic(&self.dir.join("ca-bundle.pem"), &bundle)
    }

    fn save(&self) -> Result<()> {
        let bytes = serde_json::to_vec_pretty(&self.manifest)
            .map_err(|_| PkiError::Io("cannot encode PKI manifest".into()))?;
        write_atomic(&self.dir.join(MANIFEST_FILE), &bytes)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CertificateIdentity {
    pub node_id: String,
    pub role: NodeRole,
    pub serial: String,
    pub fingerprint: String,
    pub not_before_ms: u64,
    pub not_after_ms: u64,
}

pub fn certificate_identity(der: &[u8]) -> Result<CertificateIdentity> {
    let cert = parsed_certificate(der)?;
    let sans = cert
        .subject_alternative_name()
        .map_err(|_| PkiError::Corrupt("invalid certificate SAN extension".into()))?
        .ok_or_else(|| PkiError::Corrupt("certificate has no SAN extension".into()))?;
    let mut identity = None;
    for name in sans.value.general_names.iter() {
        if let GeneralName::URI(uri) = name
            && let Some(rest) = uri.strip_prefix("urn:flowra:node:")
            && let Some((role, node_id)) = rest.split_once(':')
        {
            let role = match role {
                "coordinator" => NodeRole::Coordinator,
                "worker" => NodeRole::Worker,
                _ => continue,
            };
            if validate_node_id(node_id).is_ok() {
                identity = Some((node_id.to_owned(), role));
            }
        }
    }
    let (node_id, role) = identity
        .ok_or_else(|| PkiError::Corrupt("certificate lacks Flowra node identity SAN".into()))?;
    let not_before = cert.validity().not_before.timestamp() as u64 * 1000;
    let not_after = cert.validity().not_after.timestamp() as u64 * 1000;
    Ok(CertificateIdentity {
        node_id,
        role,
        serial: serial_hex(cert.raw_serial()),
        fingerprint: sha256_hex(der),
        not_before_ms: not_before,
        not_after_ms: not_after,
    })
}

/// Parse a single DER certificate or a PEM certificate bundle into DER
/// entries. PEM is accepted so trust files can overlap old and new leaves or
/// CAs during rotation.
pub fn parse_certificate_bundle(bytes: &[u8]) -> Result<Vec<Vec<u8>>> {
    if bytes.starts_with(b"-----BEGIN CERTIFICATE-----") {
        let text = std::str::from_utf8(bytes)
            .map_err(|_| PkiError::Corrupt("certificate PEM is not UTF-8".into()))?;
        let mut output = Vec::new();
        let mut in_block = false;
        let mut encoded = String::new();
        for line in text.lines() {
            let line = line.trim();
            if line == "-----BEGIN CERTIFICATE-----" {
                if in_block {
                    return Err(PkiError::Corrupt("nested certificate PEM".into()));
                }
                in_block = true;
                encoded.clear();
            } else if line == "-----END CERTIFICATE-----" {
                if !in_block {
                    return Err(PkiError::Corrupt("unexpected certificate PEM end".into()));
                }
                let der = STANDARD
                    .decode(encoded.as_bytes())
                    .map_err(|_| PkiError::Corrupt("invalid certificate PEM base64".into()))?;
                if der.is_empty() || der.len() > 64 * 1024 {
                    return Err(PkiError::Corrupt("invalid certificate PEM size".into()));
                }
                parsed_certificate(&der)?;
                output.push(der);
                in_block = false;
            } else if in_block {
                encoded.push_str(line);
                if encoded.len() > 128 * 1024 {
                    return Err(PkiError::Corrupt("certificate PEM is too large".into()));
                }
            } else if !line.is_empty() {
                return Err(PkiError::Corrupt(
                    "unexpected data in certificate PEM".into(),
                ));
            }
        }
        if in_block || output.is_empty() || output.len() > 64 {
            return Err(PkiError::Corrupt(
                "incomplete certificate PEM bundle".into(),
            ));
        }
        Ok(output)
    } else {
        if bytes.is_empty() || bytes.len() > 64 * 1024 {
            return Err(PkiError::Corrupt("invalid DER certificate size".into()));
        }
        parsed_certificate(bytes)?;
        Ok(vec![bytes.to_vec()])
    }
}

pub fn certificate_serial_hex(der: &[u8]) -> Result<String> {
    Ok(serial_hex(parsed_certificate(der)?.raw_serial()))
}

pub fn certificate_fingerprint(der: &[u8]) -> String {
    sha256_hex(der)
}

fn parsed_certificate(der: &[u8]) -> Result<X509Certificate<'_>> {
    let (_, cert) = X509Certificate::from_der(der)
        .map_err(|_| PkiError::Corrupt("invalid X.509 certificate".into()))?;
    Ok(cert)
}

fn generate_ca(common_name: &str, validity_secs: u64) -> Result<(Vec<u8>, Vec<u8>, String)> {
    validate_validity(validity_secs)?;
    let mut params = CertificateParams::default();
    params
        .distinguished_name
        .push(DnType::CommonName, common_name.to_owned());
    params.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
    params.use_authority_key_identifier_extension = true;
    params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    let serial = random_serial();
    params.serial_number = Some(SerialNumber::from_slice(&serial));
    let now = SystemTime::now();
    params.not_before = (now - Duration::from_secs(60)).into();
    params.not_after = (now + Duration::from_secs(validity_secs)).into();
    let key = KeyPair::generate_for(&PKCS_ECDSA_P384_SHA384)
        .map_err(|_| PkiError::Io("cannot generate CA key".into()))?;
    let cert = params
        .self_signed(&key)
        .map_err(|_| PkiError::Io("cannot sign CA certificate".into()))?;
    let der = cert.der().to_vec();
    let serial_hex = serial_hex(parsed_certificate(&der)?.raw_serial());
    Ok((der, key.serialize_der(), serial_hex))
}

fn validate_node_id(node_id: &str) -> Result<()> {
    if !(1..=64).contains(&node_id.len())
        || !node_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err(PkiError::InvalidArgument(
            "node ID must be 1..=64 ASCII letters, digits, '.', '_' or '-'".into(),
        ));
    }
    Ok(())
}

fn validate_validity(validity_secs: u64) -> Result<()> {
    if !(MIN_VALIDITY_SECS..=MAX_VALIDITY_SECS).contains(&validity_secs) {
        return Err(PkiError::InvalidArgument(
            "certificate validity must be 60 seconds..=10 years".into(),
        ));
    }
    Ok(())
}

fn validate_dns_name(name: &str) -> Result<()> {
    if name.is_empty() || name.len() > 253 || !name.is_ascii() {
        return Err(PkiError::InvalidArgument("invalid DNS SAN".into()));
    }
    let valid = name
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'-');
    if !valid || name.starts_with('-') || name.ends_with('-') || name.contains("..") {
        return Err(PkiError::InvalidArgument("invalid DNS SAN".into()));
    }
    Ok(())
}

fn random_serial() -> Vec<u8> {
    let mut bytes = [0u8; 16];
    loop {
        if getrandom::fill(&mut bytes).is_ok() {
            bytes[0] = (bytes[0] & 0x7f) | 0x01;
            return bytes.to_vec();
        }
        std::thread::yield_now();
    }
}

fn normalize_serial(serial: &str) -> Result<String> {
    let normalized = serial.trim().to_ascii_lowercase();
    if normalized.is_empty()
        || normalized.len() > 64
        || !normalized.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return Err(PkiError::InvalidArgument(
            "invalid certificate serial".into(),
        ));
    }
    Ok(normalized)
}

fn serial_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        use std::fmt::Write;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

fn pem(label: &str, der: &[u8]) -> String {
    let encoded = STANDARD.encode(der);
    let mut out = format!("-----BEGIN {label}-----\n");
    for chunk in encoded.as_bytes().chunks(64) {
        out.push_str(std::str::from_utf8(chunk).unwrap_or_default());
        out.push('\n');
    }
    out.push_str(&format!("-----END {label}-----\n"));
    out
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn unix_secs(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn write_private(path: &Path, bytes: &[u8]) -> Result<()> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    fs::create_dir_all(parent).map_err(|_| PkiError::Io("cannot create key directory".into()))?;
    let mut suffix = [0u8; 8];
    getrandom::fill(&mut suffix).map_err(|_| PkiError::Io("randomness unavailable".into()))?;
    let temporary = parent.join(format!(
        ".{}.tmp-{:016x}",
        path.file_name().and_then(|n| n.to_str()).unwrap_or("key"),
        u64::from_be_bytes(suffix)
    ));
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let result = (|| -> std::io::Result<()> {
        let mut file = options.open(&temporary)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        fs::rename(&temporary, path)
    })();
    if let Err(error) = result {
        let _ = fs::remove_file(&temporary);
        return Err(PkiError::Io(format!(
            "cannot atomically save private key: {error}"
        )));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o600));
    }
    Ok(())
}

fn write_atomic(path: &Path, bytes: &[u8]) -> Result<()> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    fs::create_dir_all(parent).map_err(|_| PkiError::Io("cannot create PKI directory".into()))?;
    let mut suffix = [0u8; 8];
    getrandom::fill(&mut suffix).map_err(|_| PkiError::Io("randomness unavailable".into()))?;
    let temporary = parent.join(format!(
        ".{}.tmp-{:016x}",
        path.file_name().and_then(|n| n.to_str()).unwrap_or("pki"),
        u64::from_be_bytes(suffix)
    ));
    let result = (|| -> std::io::Result<()> {
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        fs::rename(&temporary, path)
    })();
    if let Err(error) = result {
        let _ = fs::remove_file(&temporary);
        return Err(PkiError::Io(format!(
            "cannot atomically save PKI file: {error}"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn issues_rotates_revokes_and_keeps_ca_overlap() {
        let dir = tempfile::tempdir().unwrap();
        let pki_path = dir.path().join("pki");
        let mut pki = PkiStore::init(&pki_path, "Flowra Test CA", 3600).unwrap();
        let issued = pki
            .issue_node(
                "worker-a",
                NodeRole::Worker,
                &["worker-a.example.test".into()],
                &["192.0.2.10".parse().unwrap()],
                3600,
            )
            .unwrap();
        let der = fs::read(pki_path.join(&issued.cert_file)).unwrap();
        let identity = certificate_identity(&der).unwrap();
        assert_eq!(identity.node_id, "worker-a");
        assert_eq!(identity.role, NodeRole::Worker);
        assert_eq!(identity.serial, issued.serial);
        assert_eq!(certificate_serial_hex(&der).unwrap(), issued.serial);

        let rotated = pki
            .rotate_node("worker-a", &["worker-a.example.test".into()], &[], 3600)
            .unwrap();
        assert_ne!(rotated.serial, issued.serial);
        let trust = fs::read(pki_path.join(&rotated.trust_bundle_file)).unwrap();
        let bundle = parse_certificate_bundle(&trust).unwrap();
        assert_eq!(bundle.len(), 2, "old and new leaf overlap in trust bundle");

        let revoked = pki.revoke_serial("worker-a", &issued.serial).unwrap();
        assert_eq!(revoked.serial, issued.serial);
        let trust =
            parse_certificate_bundle(&fs::read(pki_path.join(&rotated.trust_bundle_file)).unwrap())
                .unwrap();
        assert_eq!(trust.len(), 1);
        assert_eq!(certificate_serial_hex(&trust[0]).unwrap(), rotated.serial);

        let old_ca_der = fs::read(pki_path.join("ca.der")).unwrap();
        let new_ca_serial = pki.rotate_ca("Flowra Next CA", 3600).unwrap();
        assert_ne!(new_ca_serial, issued.serial);
        let cas =
            parse_certificate_bundle(&fs::read(pki_path.join("ca-bundle.pem")).unwrap()).unwrap();
        assert_eq!(cas.len(), 2);
        assert!(
            cas.contains(&old_ca_der),
            "previous CA remains trusted during overlap"
        );
        assert_eq!(cas.len(), 2);
        pki.retire_previous_ca().unwrap();
        let cas =
            parse_certificate_bundle(&fs::read(pki_path.join("ca-bundle.pem")).unwrap()).unwrap();
        assert_eq!(cas.len(), 1);

        let reopened = PkiStore::open(&pki_path).unwrap();
        assert!(reopened.is_revoked(&issued.serial));
        assert_eq!(
            reopened.node("worker-a").unwrap().active.serial,
            rotated.serial
        );
    }

    #[test]
    fn rejects_invalid_names_missing_identity_and_untrusted_inputs() {
        let dir = tempfile::tempdir().unwrap();
        let pki_path = dir.path().join("pki");
        let mut pki = PkiStore::init(&pki_path, "Flowra Test CA", 3600).unwrap();
        assert!(
            pki.issue_node("bad id", NodeRole::Worker, &["a.test".into()], &[], 3600)
                .is_err()
        );
        assert!(
            pki.issue_node("w", NodeRole::Worker, &[], &[], 3600)
                .is_err()
        );
        assert!(
            pki.issue_node("w", NodeRole::Worker, &["bad host".into()], &[], 3600)
                .is_err()
        );
        assert!(
            pki.issue_node("w", NodeRole::Worker, &["a.test".into()], &[], 10)
                .is_err()
        );
        assert!(
            pki.issue_node("w", NodeRole::Worker, &["a.test".into()], &[], 3600)
                .is_ok()
        );
        assert!(
            pki.issue_node("w", NodeRole::Worker, &["a.test".into()], &[], 3600)
                .is_err()
        );
        assert!(parse_certificate_bundle(b"not a certificate").is_err());
        assert!(PkiStore::init(&pki_path, "Again", 3600).is_err());
    }
}
