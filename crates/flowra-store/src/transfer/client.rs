use super::*;
use std::{sync::Arc, time::Instant};
use tokio::{net::TcpStream, sync::Mutex, time::timeout};
use tokio_rustls::{TlsConnector, client::TlsStream};

struct Connection {
    stream: TlsStream<TcpStream>,
    sequence: u32,
    opened: Instant,
    used: Instant,
}

impl Connection {
    async fn open(config: &Arc<Config>, id: &str) -> Result<Self> {
        let peer = config.peers.get(id).ok_or_else(invalid)?;
        let name = transport::server_name(&peer.server_name).map_err(|_| invalid())?;
        let cfg = config.clone();
        let tls = tokio::task::spawn_blocking(move || {
            transport::client_config(&cfg.ca, Some(&cfg.certificate), Some(&cfg.key))
        })
        .await
        .map_err(|_| invalid())?
        .map_err(|_| invalid())?;
        let tcp = TcpStream::connect(peer.address).await?;
        tcp.set_nodelay(true)?;
        let stream = TlsConnector::from(Arc::new(tls)).connect(name, tcp).await?;
        let cert = stream
            .get_ref()
            .1
            .peer_certificates()
            .and_then(|certs| certs.first())
            .ok_or_else(invalid)?
            .clone();
        let cfg = config.clone();
        let identity = tokio::task::spawn_blocking(move || cfg.verify(&cert))
            .await
            .map_err(|_| invalid())?
            .map_err(|_| invalid())?;
        if identity != id {
            return Err(invalid());
        }
        Ok(Self {
            stream,
            sequence: 0,
            opened: Instant::now(),
            used: Instant::now(),
        })
    }

    async fn request(
        &mut self,
        limit: u32,
        key: Key,
        publish: Option<&[u8]>,
    ) -> Result<Option<Vec<u8>>> {
        let size = publish.map_or(0, |data| data.len() as u32);
        self.sequence += 1;
        let mut header = [0u8; 46];
        header[..4].copy_from_slice(MAGIC);
        header[4..8].copy_from_slice(&self.sequence.to_be_bytes());
        header[8] = if publish.is_some() { PUT } else { GET };
        header[9..42].copy_from_slice(&key.0);
        header[42..].copy_from_slice(&size.to_be_bytes());
        self.stream.write_all(&header).await?;
        self.stream.flush().await?;
        let first = response(&mut self.stream, self.sequence).await?;
        match (publish, first) {
            (Some(data), (READY, granted)) if size == granted => {
                self.stream.write_all(data).await?;
                self.stream.flush().await?;
                if response(&mut self.stream, self.sequence).await? != (OK, size) {
                    return Err(invalid());
                }
                Ok(None)
            }
            (None, (MISS, 0)) => Ok(None),
            (None, (OK, n)) if (1..=limit).contains(&n) => {
                let mut data = vec![0; n as usize];
                self.stream.read_exact(&mut data).await?;
                if !key.matches(&data) {
                    return Err(invalid());
                }
                reply(&mut self.stream, self.sequence, OK, n).await?;
                Ok(Some(data))
            }
            _ => Err(invalid()),
        }
    }
}

#[derive(Default)]
struct Channel {
    connection: Option<Connection>,
    failed: Option<Instant>,
}

/// One ordered TLS connection per allowed producer per native session.
/// Cancelling a request always drops the connection with its partial frame.
pub struct Client {
    config: Arc<Config>,
    channels: BTreeMap<String, Mutex<Channel>>,
}

impl Client {
    pub fn new(config: Config) -> Self {
        let channels = config
            .peers
            .keys()
            .map(|id| (id.clone(), Mutex::default()))
            .collect();
        Self {
            config: Arc::new(config),
            channels,
        }
    }

    pub fn node(&self) -> &str {
        self.config.node()
    }

    pub async fn publish(&self, kind: ObjectKind, digest: &str, data: &[u8]) {
        if (1..=self.config.limit() as usize).contains(&data.len())
            && let Some(key) = Key::new(kind, digest)
        {
            self.exchange(self.node(), key, Some(data)).await;
        }
    }

    pub async fn fetch(&self, node: &str, kind: ObjectKind, digest: &str) -> Option<Vec<u8>> {
        self.exchange(node, Key::new(kind, digest)?, None).await
    }

    async fn exchange(&self, id: &str, key: Key, publish: Option<&[u8]>) -> Option<Vec<u8>> {
        let deadline = self.config.timeout();
        let mut channel = timeout(deadline, self.channels.get(id)?.lock())
            .await
            .ok()?;
        if channel
            .failed
            .is_some_and(|failed| failed.elapsed() < deadline.max(Duration::from_secs(1)))
        {
            return None;
        }
        let result = timeout(deadline, async {
            let mut connection = match channel.connection.take() {
                Some(conn)
                    if conn.sequence < MAX_REQUESTS
                        && conn.opened.elapsed() < Duration::from_secs(25)
                        && conn.used.elapsed() < deadline / 2 =>
                {
                    conn
                }
                _ => Connection::open(&self.config, id).await?,
            };
            let outcome = connection
                .request(self.config.limit(), key, publish)
                .await?;
            connection.used = Instant::now();
            channel.connection = Some(connection);
            Ok::<_, Error>(outcome)
        })
        .await;
        match result {
            Ok(Ok(data)) => {
                channel.failed = None;
                data
            }
            _ => {
                channel.failed = Some(Instant::now());
                None
            }
        }
    }
}
