use super::Settings;
use crate::config::valid_id;
use std::collections::BTreeMap;
use std::fs::File;
use std::io::Read;
use std::path::Path;
use std::sync::Arc;
use tokio_rustls::rustls::{
    ClientConfig, RootCertStore, ServerConfig,
    crypto::aws_lc_rs::default_provider,
    pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer},
    server::WebPkiClientVerifier,
    version::TLS13,
};
use tokio_rustls::{TlsAcceptor, TlsConnector};

pub type Pins = BTreeMap<String, CertificateDer<'static>>;

fn load(file: &Path) -> Result<Vec<u8>, &'static str> {
    let mut data = Vec::new();
    File::open(file)
        .map_err(|_| "cannot open credential")?
        .take(65537)
        .read_to_end(&mut data)
        .map_err(|_| "cannot read credential")?;
    if !(1..=65536).contains(&data.len()) {
        return Err("invalid credential size");
    }
    Ok(data)
}

pub struct Credentials {
    roots: RootCertStore,
    chain: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
}

impl Credentials {
    pub fn load(base: &Path, settings: &Settings) -> Result<Self, &'static str> {
        let mut roots = RootCertStore::empty();
        roots
            .add(load(&base.join(&settings.ca))?.into())
            .map_err(|_| "invalid CA")?;
        let chain = vec![load(&base.join(&settings.certificate))?.into()];
        let key = PrivatePkcs8KeyDer::from(load(&base.join(&settings.key))?).into();
        Ok(Self { roots, chain, key })
    }

    pub fn server(
        &self,
        base: &Path,
        workers: &BTreeMap<String, std::path::PathBuf>,
    ) -> Result<(TlsAcceptor, Pins), &'static str> {
        if !(1..=32).contains(&workers.len()) {
            return Err("expected 1..=32 worker certificates");
        }
        let mut pins = Pins::new();
        for (id, path) in workers {
            let cert = CertificateDer::from(load(&base.join(path))?);
            if !valid_id(id) || self.chain.contains(&cert) || pins.values().any(|c| c == &cert) {
                return Err("invalid worker ID or reused certificate");
            }
            pins.insert(id.clone(), cert);
        }
        let provider = Arc::new(default_provider());
        let verifier = WebPkiClientVerifier::builder_with_provider(
            Arc::new(self.roots.clone()),
            provider.clone(),
        )
        .build()
        .map_err(|_| "invalid client trust store")?;
        let mut server = ServerConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&TLS13])
            .map_err(|_| "TLS 1.3 unavailable")?
            .with_client_cert_verifier(verifier)
            .with_single_cert(self.chain.clone(), self.key.clone_key())
            .map_err(|_| "invalid server certificate or key")?;
        server.send_tls13_tickets = 0;
        Ok((TlsAcceptor::from(Arc::new(server)), pins))
    }

    pub fn client(&self) -> Result<TlsConnector, &'static str> {
        let client = ClientConfig::builder_with_provider(Arc::new(default_provider()))
            .with_protocol_versions(&[&TLS13])
            .map_err(|_| "TLS 1.3 unavailable")?
            .with_root_certificates(self.roots.clone())
            .with_client_auth_cert(self.chain.clone(), self.key.clone_key())
            .map_err(|_| "invalid worker certificate or key")?;
        Ok(TlsConnector::from(Arc::new(client)))
    }
}
