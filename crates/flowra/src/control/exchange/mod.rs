//! One authenticated data stream per scheduled pair, owned by its two slots.
mod protocol;

use super::tls::{Credentials, ServerAssets};
use super::{HANDSHAKE, Result, before};
use crate::dispatch::{Allocation, Outcome};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::Instant;
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Config {
    peers: BTreeMap<String, PathBuf>,
    #[serde(default)]
    listen: Option<SocketAddr>,
    #[serde(default)]
    peer_addresses: BTreeMap<String, SocketAddr>,
    batch_records: usize,
    consume_delay_ms: u64,
}

pub(crate) struct Network {
    credentials: Credentials,
    server: ServerAssets,
    peer_addresses: BTreeMap<String, IpAddr>,
    config: Config,
}

impl Network {
    pub(super) fn new(
        config: Config,
        node: &str,
        base: &Path,
        credentials: &Credentials,
        mode: flowra_security::Mode,
    ) -> Result<Self> {
        if !(1..=protocol::MAX_RECORDS).contains(&config.batch_records)
            || config.consume_delay_ms > 250
            || config.peers.contains_key(node)
            || config.peers.len() > 8
        {
            return Err("invalid exchange settings");
        }
        let listen = config
            .listen
            .unwrap_or_else(|| "127.0.0.1:0".parse().expect("valid address"));
        if mode.is_production() {
            if listen.ip().is_loopback()
                || listen.ip().is_unspecified()
                || listen.ip().is_multicast()
            {
                return Err("production exchange.listen must be a concrete non-loopback address");
            }
        } else if !listen.ip().is_loopback() {
            return Err("development exchange.listen must be loopback");
        }
        let mut peer_addresses = BTreeMap::new();
        for peer in config.peers.keys() {
            let address = match config.peer_addresses.get(peer) {
                Some(address) => {
                    flowra_security::validate_connect(*address, mode)
                        .map_err(|_| "invalid exchange.peer_addresses")?;
                    *address
                }
                None if mode.is_production() => {
                    return Err("production exchange requires peer_addresses for every peer");
                }
                None => "127.0.0.1:1".parse().expect("valid address"),
            };
            peer_addresses.insert(peer.clone(), address.ip());
        }
        if config
            .peer_addresses
            .keys()
            .any(|peer| !config.peers.contains_key(peer))
        {
            return Err("exchange.peer_addresses names an unknown peer");
        }
        let server = credentials.server_assets(base, &config.peers)?;
        Ok(Self {
            credentials: credentials.clone(),
            server,
            peer_addresses,
            config,
        })
    }

    pub(super) fn peers(&self) -> Vec<String> {
        self.config.peers.keys().cloned().collect()
    }
}

#[derive(Default)]
struct Stats {
    connected: bool,
    records: u64,
    frames: u64,
    window: usize,
    in_flight: usize,
    peak: usize,
    credit_wait_us: u64,
    latency_us: Vec<u64>,
    error: Option<&'static str>,
}

type Metrics = Arc<Mutex<Stats>>;

pub(crate) struct Channel {
    peer: String,
    destination: Option<u16>,
    port: u16,
    stats: Metrics,
    task: JoinHandle<()>,
}

impl Drop for Channel {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Channel {
    pub fn start(
        network: Arc<Network>,
        id: Allocation,
        peer: String,
        destination: Option<u16>,
        deadline: watch::Receiver<Instant>,
    ) -> Result<Self> {
        if !network.config.peers.contains_key(&peer)
            || destination == Some(0)
            || id.unit != u8::from(destination.is_none())
        {
            return Err("invalid_exchange_peer");
        }
        let (listener, port) = if let Some(port) = destination {
            (None, port)
        } else {
            let bind = network
                .config
                .listen
                .unwrap_or_else(|| (Ipv4Addr::LOCALHOST, 0).into());
            let socket = std::net::TcpListener::bind(bind).map_err(|_| "data_bind")?;
            socket.set_nonblocking(true).map_err(|_| "data_bind")?;
            let port = socket.local_addr().map_err(|_| "data_bind")?.port();
            (
                Some(TcpListener::from_std(socket).map_err(|_| "data_bind")?),
                port,
            )
        };
        let stats = Metrics::default();
        let metrics = stats.clone();
        let network = network.clone();
        let peer_name = peer.clone();
        let task = tokio::spawn(async move {
            let flow = protocol::Flow::new(metrics.clone(), deadline);
            let result = async {
                let expires = Instant::now() + HANDSHAKE;
                if let Some(listener) = listener {
                    let acceptor = network.server.acceptor()?;
                    let pins = network.server.pins()?;
                    let expected = pins.get(&peer_name).ok_or("data_identity")?.clone();
                    let mut stream = before(expires, async {
                        let (socket, _) = listener.accept().await.map_err(|_| "data_accept")?;
                        drop(listener);
                        socket.set_nodelay(true).map_err(|_| "data_socket")?;
                        let stream = acceptor.accept(socket).await.map_err(|_| "data_tls")?;
                        let peer_cert = stream
                            .get_ref()
                            .1
                            .peer_certificates()
                            .and_then(|c| c.first())
                            .ok_or("data_identity")?
                            .as_ref()
                            .to_vec();
                        if !expected
                            .iter()
                            .any(|cert| cert.as_ref() == peer_cert.as_slice())
                            || network.server.verify_peer(&peer_name, &peer_cert).is_err()
                        {
                            return Err("data_identity");
                        }
                        Ok(stream)
                    })
                    .await?;
                    flow.receive(
                        &mut stream,
                        &id,
                        Duration::from_millis(network.config.consume_delay_ms),
                    )
                    .await
                } else {
                    let connector = network.credentials.client()?;
                    let pins = network.server.pins()?;
                    let expected = pins.get(&peer_name).ok_or("data_identity")?.clone();
                    let peer_ip = *network
                        .peer_addresses
                        .get(&peer_name)
                        .ok_or("data_identity")?;
                    let mut stream = before(expires, async {
                        let socket = TcpStream::connect((peer_ip, port))
                            .await
                            .map_err(|_| "data_connect")?;
                        socket.set_nodelay(true).map_err(|_| "data_socket")?;
                        let name = "exchange.flowra.invalid"
                            .try_into()
                            .map_err(|_| "data_name")?;
                        let stream = connector
                            .connect(name, socket)
                            .await
                            .map_err(|_| "data_tls")?;
                        let peer_cert = stream
                            .get_ref()
                            .1
                            .peer_certificates()
                            .and_then(|c| c.first())
                            .ok_or("data_identity")?
                            .as_ref()
                            .to_vec();
                        if !expected
                            .iter()
                            .any(|cert| cert.as_ref() == peer_cert.as_slice())
                            || network.server.verify_peer(&peer_name, &peer_cert).is_err()
                        {
                            return Err("data_identity");
                        }
                        Ok(stream)
                    })
                    .await?;
                    flow.send(&mut stream, &id, network.config.batch_records)
                        .await
                }
            }
            .await;
            metrics.lock().unwrap().error = result.err();
        });
        Ok(Self {
            peer,
            destination,
            port,
            stats,
            task,
        })
    }

    pub fn started(&self, peer: &str, destination: Option<u16>) -> Outcome {
        if peer != self.peer || destination != self.destination || self.task.is_finished() {
            return Outcome::Failed;
        }
        if destination.is_none() {
            Outcome::Listening { port: self.port }
        } else {
            self.inspect()
        }
    }

    pub fn inspect(&self) -> Outcome {
        if self.task.is_finished() {
            Outcome::Failed
        } else if self.stats.lock().unwrap().connected {
            Outcome::Running
        } else {
            Outcome::Connecting
        }
    }

    pub fn health(&self) -> Value {
        let s = self.stats.lock().unwrap();
        let mut samples = s.latency_us.clone();
        let mut event = json!({
            "peer": self.peer, "port":self.port,
            "direction": if self.destination.is_some() { "send" } else { "receive" },
            "connected":s.connected && !self.task.is_finished(),
            "records":s.records, "frames":s.frames,
            "windowBytes":s.window, "inFlightBytes":s.in_flight, "peakInFlightBytes":s.peak,
            "creditWaitUs":s.credit_wait_us, "error":s.error
        });
        drop(s);
        if !samples.is_empty() {
            samples.sort_unstable();
            let percentile = |p: usize| samples[(samples.len() * p).div_ceil(100) - 1];
            event["ackUs"] =
                json!({"p50":percentile(50),"p95":percentile(95),"p99":percentile(99)});
        }
        event
    }
}
