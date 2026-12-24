use super::Settings;
use crate::config::valid_id;
use crate::transport;
use flowra_security::pki::NodeRole;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio_rustls::rustls::pki_types::CertificateDer;
use tokio_rustls::{TlsAcceptor, TlsConnector};

pub type Pins = BTreeMap<String, Vec<CertificateDer<'static>>>;

/// Credential file references for one node. Handshakes re-read these files,
/// so an atomic certificate/key/CA/revocation update is picked up by the
/// next connection attempt without restarting the process.
#[derive(Clone)]
pub struct Credentials {
    ca: PathBuf,
    certificate: PathBuf,
    key: PathBuf,
    revocations: Option<PathBuf>,
}

impl Credentials {
    pub fn load(base: &Path, settings: &Settings) -> Result<Self, &'static str> {
        let credentials = Self {
            ca: base.join(&settings.ca),
            certificate: base.join(&settings.certificate),
            key: base.join(&settings.key),
            revocations: settings.revocations.as_ref().map(|path| base.join(path)),
        };
        // Validate every configured file at startup, including revocation
        // state, so a missing production credential fails before binding.
        transport::root_store(&credentials.ca)?;
        transport::load_certificates(&credentials.certificate)?;
        transport::load_private_key(&credentials.key)?;
        // Build a client config once to catch certificate/key mismatch at
        // startup rather than silently looping on reconnects.
        transport::client_config(
            &credentials.ca,
            Some(&credentials.certificate),
            Some(&credentials.key),
        )?;
        transport::load_revocations(credentials.revocations.as_deref())?;
        Ok(credentials)
    }

    pub fn server_assets(
        &self,
        base: &Path,
        workers: &BTreeMap<String, PathBuf>,
    ) -> Result<ServerAssets, &'static str> {
        if !(1..=32).contains(&workers.len()) {
            return Err("expected 1..=32 worker certificates");
        }
        let assets = ServerAssets {
            credentials: self.clone(),
            workers: workers
                .iter()
                .map(|(id, path)| (id.clone(), base.join(path)))
                .collect(),
        };
        // Validate IDs, bundles, duplicates and coordinator leaf reuse now.
        assets.pins()?;
        Ok(assets)
    }

    pub fn client(&self) -> Result<TlsConnector, &'static str> {
        let config = transport::client_config(&self.ca, Some(&self.certificate), Some(&self.key))?;
        Ok(TlsConnector::from(Arc::new(config)))
    }

    pub fn revocations(&self) -> Result<BTreeSet<String>, &'static str> {
        transport::load_revocations(self.revocations.as_deref())
    }

    pub fn verify_peer(
        &self,
        certificate_der: &[u8],
        node_id: &str,
        role: NodeRole,
    ) -> Result<(), &'static str> {
        let revoked = self.revocations()?;
        transport::check_not_revoked(&revoked, certificate_der)?;
        transport::check_node_identity(certificate_der, node_id, role)
    }
}

#[derive(Clone)]
pub struct ServerAssets {
    credentials: Credentials,
    workers: BTreeMap<String, PathBuf>,
}

impl ServerAssets {
    /// Re-read the local server certificate/key and build a fresh acceptor.
    pub fn acceptor(&self) -> Result<TlsAcceptor, &'static str> {
        let config = transport::server_config(
            &self.credentials.certificate,
            &self.credentials.key,
            Some(&self.credentials.ca),
        )?;
        Ok(TlsAcceptor::from(Arc::new(config)))
    }

    /// Re-read all peer trust bundles. A PEM bundle may contain the old and
    /// new leaf certificates of one peer during a controlled rotation.
    pub fn pins(&self) -> Result<Pins, &'static str> {
        let own = transport::load_certificates(&self.credentials.certificate)?;
        let mut pins = Pins::new();
        let mut seen = BTreeSet::new();
        for (id, path) in &self.workers {
            if !valid_id(id) {
                return Err("invalid worker ID");
            }
            let metadata =
                std::fs::symlink_metadata(path).map_err(|_| "invalid worker trust bundle")?;
            if metadata.file_type().is_symlink()
                || !metadata.is_file()
                || metadata.len() > 64 * 1024
            {
                return Err("invalid worker trust bundle");
            }
            // An empty bundle is the expected state after every certificate
            // for a node has been revoked. It is still mapped so handshakes
            // reach the explicit identity rejection instead of failing to
            // start the listener.
            let bundle = if metadata.len() == 0 {
                Vec::new()
            } else {
                transport::load_certificates(path).map_err(|_| "invalid worker trust bundle")?
            };
            for cert in &bundle {
                if own.contains(cert) || !seen.insert(cert.to_vec()) {
                    return Err("reused worker certificate");
                }
            }
            pins.insert(id.clone(), bundle);
        }
        Ok(pins)
    }

    pub fn verify_peer(&self, node_id: &str, certificate_der: &[u8]) -> Result<(), &'static str> {
        let pins = self.pins()?;
        let allowed = pins.get(node_id).ok_or("identity_mismatch")?;
        let cert = CertificateDer::from(certificate_der.to_vec());
        if !allowed.contains(&cert) {
            return Err("identity_mismatch");
        }
        self.credentials
            .verify_peer(certificate_der, node_id, NodeRole::Worker)
    }
}
