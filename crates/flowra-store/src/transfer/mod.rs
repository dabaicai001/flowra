//! P07. A Worker-owned, bounded, non-authoritative in-memory chunk service.
//! A trusted source publishes *after* durable PUT. A sink requests by verified
//! manifest digest and falls back to that same durable object on any failure.
//! No job can supply a network endpoint or credential.

mod client;
mod server;
#[cfg(test)]
mod tests;

pub use client::Client;
pub use server::{Metrics, TransferSample, serve};

use crate::ObjectKind;
use flowra_security::{Mode, pki::NodeRole, transport};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{Error, ErrorKind, Result},
    net::SocketAddr,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

const MAGIC: &[u8; 4] = b"FRT1";
const PUT: u8 = 1;
const GET: u8 = 2;
const MISS: u8 = 0;
const READY: u8 = 1;
const OK: u8 = 2;
const MAX_REQUESTS: u32 = 256;
const MAX_CHUNK: u32 = 16 * 1024 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Peer {
    address: SocketAddr,
    server_name: String,
    trust: PathBuf,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Config {
    node: String,
    ca: PathBuf,
    certificate: PathBuf,
    key: PathBuf,
    revocations: PathBuf,
    peers: BTreeMap<String, Peer>,
    cache_bytes: usize,
    in_flight_bytes: u32,
    timeout_ms: u64,
    #[serde(default = "default_ttl")]
    ttl_seconds: u64,
}

fn default_ttl() -> u64 {
    300
}

fn invalid() -> Error {
    Error::new(ErrorKind::InvalidData, "invalid transfer frame or identity")
}

impl Config {
    pub fn load(path: &Path, mode: Mode) -> std::result::Result<Self, &'static str> {
        let mut config: Self = serde_json::from_slice(&transport::load_file(path)?)
            .map_err(|_| "invalid transfer configuration")?;
        let base = path.parent().ok_or("transfer directory required")?;
        if !config.peers.contains_key(&config.node)
            || !(1..=32).contains(&config.peers.len())
            || !(65536..=1024 * 1024 * 1024).contains(&config.cache_bytes)
            || !(65536..=256 * 1024 * 1024).contains(&config.in_flight_bytes)
            || !(50..=30000).contains(&config.timeout_ms)
            || !(1..=3600).contains(&config.ttl_seconds)
        {
            return Err("invalid transfer peer list or limits");
        }
        config.ca = base.join(config.ca);
        config.certificate = base.join(config.certificate);
        config.key = base.join(config.key);
        config.revocations = base.join(config.revocations);
        let mut addresses = BTreeSet::new();
        for (id, peer) in &mut config.peers {
            flowra_security::validate_connect(peer.address, mode)
                .map_err(|_| "invalid transfer peer address")?;
            if !addresses.insert(peer.address) {
                return Err("duplicate transfer peer address");
            }
            transport::server_name(&peer.server_name)?;
            peer.trust = base.join(&peer.trust);
            let meta = std::fs::symlink_metadata(&peer.trust)
                .map_err(|_| "invalid transfer trust bundle")?;
            if !meta.is_file() {
                return Err("invalid transfer trust bundle");
            }
            // Revoking a node empties its trust bundle. Keep unrelated peers
            // available; the empty pin set still rejects every handshake.
            if meta.len() == 0 && *id != config.node {
                continue;
            }
            for cert in transport::load_certificates(&peer.trust)? {
                transport::check_node_identity(&cert, id, NodeRole::Worker)?;
            }
        }
        let own = transport::load_certificates(&config.certificate)?;
        if config.verify(&own[0]).as_deref() != Ok(config.node.as_str()) {
            return Err("invalid transfer identity");
        }
        transport::client_config(&config.ca, Some(&config.certificate), Some(&config.key))?;
        transport::server_config(&config.certificate, &config.key, Some(&config.ca))?;
        Ok(config)
    }

    pub fn address(&self) -> SocketAddr {
        self.peers[&self.node].address
    }

    pub fn node(&self) -> &str {
        &self.node
    }

    fn timeout(&self) -> Duration {
        Duration::from_millis(self.timeout_ms)
    }

    fn limit(&self) -> u32 {
        MAX_CHUNK
            .min(self.in_flight_bytes)
            .min(self.cache_bytes as u32)
    }

    fn verify(&self, der: &[u8]) -> std::result::Result<String, &'static str> {
        let identity = flowra_security::pki::certificate_identity(der)
            .map_err(|_| "invalid transfer certificate")?;
        let peer = self
            .peers
            .get(&identity.node_id)
            .ok_or("unauthorized transfer peer")?;
        let revoked = transport::load_revocations(Some(&self.revocations))?;
        transport::check_not_revoked(&revoked, der)?;
        if identity.role != NodeRole::Worker
            || !transport::load_certificates(&peer.trust)?
                .iter()
                .any(|pin| pin.as_ref() == der)
        {
            return Err("transfer identity mismatch");
        }
        Ok(identity.node_id)
    }
}

// Fixed-size header, independent of caller-provided lengths. The key is the
// object namespace plus the raw SHA-256 digest, never a path or object URL.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Key([u8; 33]);

impl Key {
    fn new(kind: ObjectKind, digest: &str) -> Option<Self> {
        let mut key = [0; 33];
        key[0] = match kind {
            ObjectKind::Snapshot => 1,
            ObjectKind::LogShard => 2,
            _ => return None,
        };
        hex::decode_to_slice(digest, &mut key[1..]).ok()?;
        Some(Self(key))
    }

    fn matches(self, bytes: &[u8]) -> bool {
        Sha256::digest(bytes)[..] == self.0[1..]
    }
}

async fn reply(
    stream: &mut (impl AsyncWrite + Unpin),
    sequence: u32,
    status: u8,
    size: u32,
) -> Result<()> {
    let mut bytes = [0; 9];
    bytes[..4].copy_from_slice(&sequence.to_be_bytes());
    bytes[4] = status;
    bytes[5..].copy_from_slice(&size.to_be_bytes());
    stream.write_all(&bytes).await?;
    stream.flush().await
}

async fn response(stream: &mut (impl AsyncRead + Unpin), sequence: u32) -> Result<(u8, u32)> {
    if stream.read_u32().await? != sequence {
        return Err(invalid());
    }
    Ok((stream.read_u8().await?, stream.read_u32().await?))
}
