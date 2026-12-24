//! Shared TLS trust loading for control, management API, Studio and CLI.
//!
//! Files are re-read when a new TLS handshake is built so atomic certificate,
//! CA bundle and revocation updates take effect without restarting listeners.

use std::fs::File;
use std::io::Read;
use std::path::Path;
use std::sync::Arc;
use tokio_rustls::rustls::{
    ClientConfig, RootCertStore, ServerConfig,
    crypto::aws_lc_rs::default_provider,
    pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName},
    server::WebPkiClientVerifier,
    version::TLS13,
};

const MAX_CREDENTIAL_BYTES: u64 = 64 * 1024;

pub(crate) fn load_file(path: &Path) -> Result<Vec<u8>, &'static str> {
    let mut data = Vec::new();
    File::open(path)
        .map_err(|_| "cannot open credential")?
        .take(MAX_CREDENTIAL_BYTES + 1)
        .read_to_end(&mut data)
        .map_err(|_| "cannot read credential")?;
    if !(1..=MAX_CREDENTIAL_BYTES).contains(&(data.len() as u64)) {
        return Err("invalid credential size");
    }
    Ok(data)
}

pub(crate) fn load_certificates(path: &Path) -> Result<Vec<CertificateDer<'static>>, &'static str> {
    let bytes = load_file(path)?;
    let bundle = flowra_security::pki::parse_certificate_bundle(&bytes)
        .map_err(|_| "invalid certificate")?;
    Ok(bundle.into_iter().map(CertificateDer::from).collect())
}

pub(crate) fn load_private_key(path: &Path) -> Result<PrivateKeyDer<'static>, &'static str> {
    let bytes = load_file(path)?;
    Ok(PrivatePkcs8KeyDer::from(bytes).into())
}

pub(crate) fn root_store(path: &Path) -> Result<RootCertStore, &'static str> {
    let mut roots = RootCertStore::empty();
    for cert in load_certificates(path)? {
        roots.add(cert).map_err(|_| "invalid CA")?;
    }
    if roots.is_empty() {
        return Err("empty CA bundle");
    }
    Ok(roots)
}

/// Server config asserting Flowra's TLS 1.3 floor. If `client_ca` is set,
/// clients must present a certificate signed by that CA.
pub(crate) fn server_config(
    certificate: &Path,
    key: &Path,
    client_ca: Option<&Path>,
) -> Result<ServerConfig, &'static str> {
    let chain = load_certificates(certificate)?;
    let key = load_private_key(key)?;
    let provider = Arc::new(default_provider());
    let builder = ServerConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(&[&TLS13])
        .map_err(|_| "TLS 1.3 unavailable")?;
    let mut server = match client_ca {
        Some(path) => {
            let verifier =
                WebPkiClientVerifier::builder_with_provider(Arc::new(root_store(path)?), provider)
                    .build()
                    .map_err(|_| "invalid client trust store")?;
            builder
                .with_client_cert_verifier(verifier)
                .with_single_cert(chain, key)
                .map_err(|_| "invalid server certificate or key")?
        }
        None => builder
            .with_no_client_auth()
            .with_single_cert(chain, key)
            .map_err(|_| "invalid server certificate or key")?,
    };
    server.send_tls13_tickets = 0;
    Ok(server)
}

pub(crate) fn client_config(
    ca: &Path,
    certificate: Option<&Path>,
    key: Option<&Path>,
) -> Result<ClientConfig, &'static str> {
    let roots = root_store(ca)?;
    let builder = ClientConfig::builder_with_provider(Arc::new(default_provider()))
        .with_protocol_versions(&[&TLS13])
        .map_err(|_| "TLS 1.3 unavailable")?
        .with_root_certificates(roots);
    match (certificate, key) {
        (Some(certificate), Some(key)) => {
            let chain = load_certificates(certificate)?;
            let key = load_private_key(key)?;
            builder
                .with_client_auth_cert(chain, key)
                .map_err(|_| "invalid client certificate or key")
        }
        (None, None) => Ok(builder.with_no_client_auth()),
        _ => Err("client certificate and key must be configured together"),
    }
}

pub(crate) fn server_name(name: &str) -> Result<ServerName<'static>, &'static str> {
    if name.is_empty() || name.len() > 253 {
        return Err("invalid server name");
    }
    ServerName::try_from(name.to_owned()).map_err(|_| "invalid server name")
}

/// Load revoked serial numbers from either a JSON array of serial hex
/// strings or a `pki.json` manifest with a `revoked` array. Missing or
/// malformed files fail closed.
pub(crate) fn load_revocations(
    path: Option<&Path>,
) -> Result<std::collections::BTreeSet<String>, &'static str> {
    let Some(path) = path else {
        return Ok(Default::default());
    };
    let bytes = load_file(path).map_err(|_| "revocations_unavailable")?;
    parse_revocations(&bytes)
}

pub(crate) fn parse_revocations(
    bytes: &[u8],
) -> Result<std::collections::BTreeSet<String>, &'static str> {
    use std::collections::BTreeSet;
    let value: serde_json::Value =
        serde_json::from_slice(bytes).map_err(|_| "revocations_invalid")?;
    let mut output = BTreeSet::new();
    if let Some(items) = value.as_array() {
        for item in items {
            let serial = item.as_str().ok_or("revocations_invalid")?;
            validate_serial(serial)?;
            output.insert(serial.to_ascii_lowercase());
        }
    } else if let Some(items) = value.get("revoked").and_then(serde_json::Value::as_array) {
        for item in items {
            let serial = item
                .get("serial")
                .and_then(serde_json::Value::as_str)
                .ok_or("revocations_invalid")?;
            validate_serial(serial)?;
            output.insert(serial.to_ascii_lowercase());
        }
    } else {
        return Err("revocations_invalid");
    }
    Ok(output)
}

fn validate_serial(serial: &str) -> Result<(), &'static str> {
    if serial.is_empty()
        || serial.len() > 64
        || !serial.bytes().all(|byte| byte.is_ascii_hexdigit())
    {
        return Err("revocations_invalid");
    }
    Ok(())
}

pub(crate) fn check_not_revoked(
    revocations: &std::collections::BTreeSet<String>,
    certificate_der: &[u8],
) -> Result<(), &'static str> {
    let serial = flowra_security::pki::certificate_serial_hex(certificate_der)
        .map_err(|_| "invalid_peer_certificate")?;
    if revocations.contains(&serial.to_ascii_lowercase()) {
        return Err("certificate_revoked");
    }
    Ok(())
}

pub(crate) fn check_node_identity(
    certificate_der: &[u8],
    node_id: &str,
    role: flowra_security::pki::NodeRole,
) -> Result<(), &'static str> {
    let identity = flowra_security::pki::certificate_identity(certificate_der)
        .map_err(|_| "invalid_peer_certificate")?;
    if identity.node_id != node_id || identity.role != role {
        return Err("identity_mismatch");
    }
    Ok(())
}
