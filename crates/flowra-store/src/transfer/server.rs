use super::*;
use serde_json::{Value, json};
use std::{
    collections::{HashMap, VecDeque},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Instant,
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{Semaphore, SemaphorePermit},
    time::timeout,
};
use tokio_rustls::TlsAcceptor;

const MAX_CONNECTIONS: usize = 32;
const MAX_ENTRIES: usize = 4096;

#[derive(Default)]
pub struct Metrics {
    published_bytes: AtomicU64,
    remote_bytes: AtomicU64,
    remote_hits: AtomicU64,
    local_hits: AtomicU64,
    misses: AtomicU64,
    evictions: AtomicU64,
    cache_bytes: AtomicU64,
    in_flight_bytes: AtomicU64,
    peak_in_flight_bytes: AtomicU64,
    backpressure: AtomicU64,
    failures: AtomicU64,
}

/// Fixed-width counters only. No identities or record data cross the control channel.
#[derive(Clone, Copy, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TransferSample {
    in_flight_bytes: u64,
    peak_in_flight_bytes: u64,
    backpressure: u64,
    failures: u64,
    remote_bytes: u64,
}

impl Metrics {
    pub fn sample(&self) -> TransferSample {
        TransferSample {
            in_flight_bytes: self.in_flight_bytes.load(Relaxed),
            peak_in_flight_bytes: self.peak_in_flight_bytes.load(Relaxed),
            backpressure: self.backpressure.load(Relaxed),
            failures: self.failures.load(Relaxed),
            remote_bytes: self.remote_bytes.load(Relaxed),
        }
    }

    pub fn snapshot(&self) -> Value {
        json!({
            "protocol": "FRT1",
            "publishedBytes": self.published_bytes.load(Relaxed),
            "remoteBytes": self.remote_bytes.load(Relaxed),
            "remoteHits": self.remote_hits.load(Relaxed),
            "localHits": self.local_hits.load(Relaxed),
            "misses": self.misses.load(Relaxed),
            "evictions": self.evictions.load(Relaxed),
            "cacheBytes": self.cache_bytes.load(Relaxed),
            "inFlightBytes": self.in_flight_bytes.load(Relaxed),
            "peakInFlightBytes": self.peak_in_flight_bytes.load(Relaxed),
            "backpressure": self.backpressure.load(Relaxed),
            "failures": self.failures.load(Relaxed),
        })
    }
}

#[derive(Default)]
struct Cache {
    entries: HashMap<Key, Arc<Vec<u8>>>,
    fifo: VecDeque<(Instant, Key)>,
    bytes: usize,
}

struct Server {
    config: Arc<Config>,
    metrics: Arc<Metrics>,
    cache: Mutex<Cache>,
    credit: Semaphore,
}

// An in-flight GET owns the same allocation as the cache. It stays charged
// against credit even if concurrently evicted. Cancellation returns credit.
struct Credit<'a> {
    permit: SemaphorePermit<'a>,
    metrics: &'a Metrics,
}

impl Drop for Credit<'_> {
    fn drop(&mut self) {
        self.metrics
            .in_flight_bytes
            .fetch_sub(self.permit.num_permits() as u64, Relaxed);
    }
}

impl Server {
    async fn reserve(&self, size: u32) -> Result<Credit<'_>> {
        let permit = match self.credit.try_acquire_many(size) {
            Ok(permit) => permit,
            Err(_) => {
                self.metrics.backpressure.fetch_add(1, Relaxed);
                self.credit
                    .acquire_many(size)
                    .await
                    .map_err(|_| invalid())?
            }
        };
        let total = self.metrics.in_flight_bytes.fetch_add(size as u64, Relaxed) + size as u64;
        self.metrics.peak_in_flight_bytes.fetch_max(total, Relaxed);
        Ok(Credit {
            permit,
            metrics: &self.metrics,
        })
    }

    fn prune(&self, cache: &mut Cache, additional: usize) {
        let ttl = Duration::from_secs(self.config.ttl_seconds);
        while let Some((created, key)) = cache.fifo.front() {
            if created.elapsed() < ttl
                && cache.bytes + additional <= self.config.cache_bytes
                && (additional == 0 || cache.entries.len() < MAX_ENTRIES)
            {
                break;
            }
            if let Some(item) = cache.entries.remove(key) {
                cache.bytes -= item.len();
                self.metrics.evictions.fetch_add(1, Relaxed);
            }
            cache.fifo.pop_front();
        }
        self.metrics.cache_bytes.store(cache.bytes as u64, Relaxed);
    }

    fn insert(&self, key: Key, bytes: Vec<u8>) -> Result<()> {
        if !key.matches(&bytes) {
            return Err(invalid());
        }
        let mut cache = self.cache.lock().map_err(|_| invalid())?;
        self.prune(&mut cache, 0);
        if !cache.entries.contains_key(&key) {
            self.prune(&mut cache, bytes.len());
            cache.bytes += bytes.len();
            cache.entries.insert(key, Arc::new(bytes));
            cache.fifo.push_back((Instant::now(), key));
            self.metrics.cache_bytes.store(cache.bytes as u64, Relaxed);
        }
        Ok(())
    }

    fn lookup(&self, key: Key) -> Result<Option<Arc<Vec<u8>>>> {
        let mut cache = self.cache.lock().map_err(|_| invalid())?;
        self.prune(&mut cache, 0);
        Ok(cache.entries.get(&key).cloned())
    }

    async fn frame(
        &self,
        stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
        local: bool,
        sequence: u32,
    ) -> Result<()> {
        let mut header = [0u8; 45];
        stream.read_exact(&mut header).await?;
        if header[..3] != MAGIC[1..]
            || header[3..7] != sequence.to_be_bytes()
            || !matches!(header[8], 1 | 2)
        {
            return Err(invalid());
        }
        let key = Key(header[8..41].try_into().map_err(|_| invalid())?);
        let size = u32::from_be_bytes(header[41..45].try_into().map_err(|_| invalid())?);
        match header[7] {
            PUT if local && (1..=self.config.limit()).contains(&size) => {
                // Sender must wait for READY. Reserve before allocating or
                // accepting payload, so excess uploads exert backpressure.
                let _credit = self.reserve(size).await?;
                reply(stream, sequence, READY, size).await?;
                let mut bytes = vec![0; size as usize];
                stream.read_exact(&mut bytes).await?;
                self.insert(key, bytes)?;
                self.metrics.published_bytes.fetch_add(size as u64, Relaxed);
                reply(stream, sequence, OK, size).await
            }
            GET if size == 0 => {
                // Never retain an Arc while waiting for a byte permit.
                let Some(length) = self.lookup(key)?.map(|data| data.len() as u32) else {
                    self.metrics.misses.fetch_add(1, Relaxed);
                    return reply(stream, sequence, MISS, 0).await;
                };
                let _credit = self.reserve(length).await?;
                let Some(bytes) = self.lookup(key)? else {
                    self.metrics.misses.fetch_add(1, Relaxed);
                    return reply(stream, sequence, MISS, 0).await;
                };
                reply(stream, sequence, OK, length).await?;
                stream.write_all(&bytes).await?;
                stream.flush().await?;
                if response(stream, sequence).await? != (OK, length) {
                    return Err(invalid());
                }
                if local {
                    self.metrics.local_hits.fetch_add(1, Relaxed);
                } else {
                    self.metrics.remote_hits.fetch_add(1, Relaxed);
                    self.metrics.remote_bytes.fetch_add(length as u64, Relaxed);
                }
                Ok(())
            }
            _ => Err(invalid()),
        }
    }

    async fn session(&self, tcp: TcpStream) -> Result<()> {
        tcp.set_nodelay(true)?;
        let cfg = self.config.clone();
        let deadline = cfg.timeout();
        let (mut stream, local) = timeout(deadline, async {
            let tls = tokio::task::spawn_blocking(move || {
                transport::server_config(&cfg.certificate, &cfg.key, Some(&cfg.ca))
            })
            .await
            .map_err(|_| invalid())?
            .map_err(|_| invalid())?;
            let stream = TlsAcceptor::from(Arc::new(tls)).accept(tcp).await?;
            let cert = stream
                .get_ref()
                .1
                .peer_certificates()
                .and_then(|certs| certs.first())
                .ok_or_else(invalid)?
                .clone();
            let cfg = self.config.clone();
            let id = tokio::task::spawn_blocking(move || cfg.verify(&cert))
                .await
                .map_err(|_| invalid())?
                .map_err(|_| invalid())?;
            Ok::<_, Error>((stream, id == self.config.node))
        })
        .await??;
        let start = Instant::now();
        for sequence in 1..=MAX_REQUESTS {
            let mut first = [0u8; 1];
            match timeout(deadline, stream.read(&mut first)).await {
                Err(_) | Ok(Ok(0)) => break,
                Ok(Err(e)) if e.kind() == ErrorKind::UnexpectedEof => break,
                Ok(other) => {
                    other?;
                }
            }
            if first[0] != MAGIC[0] || start.elapsed() >= Duration::from_secs(30) {
                return Err(invalid());
            }
            timeout(deadline, self.frame(&mut stream, local, sequence)).await??;
        }
        Ok(())
    }
}

/// Run on a Worker-owned runtime. Dropping the runtime cancels all sockets.
pub async fn serve(config: Config, listener: TcpListener, metrics: Arc<Metrics>) {
    let slots = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    let server = Arc::new(Server {
        credit: Semaphore::new(config.in_flight_bytes as usize),
        config: Arc::new(config),
        metrics,
        cache: Mutex::new(Cache::default()),
    });
    let mut prune = tokio::time::interval(Duration::from_secs(1));
    loop {
        let accepted = tokio::select! {
            _ = prune.tick() => {
                if let Ok(mut cache) = server.cache.lock() { server.prune(&mut cache, 0); }
                continue;
            },
            result = listener.accept() => result,
        };
        let Ok((tcp, _)) = accepted else {
            server.metrics.failures.fetch_add(1, Relaxed);
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        };
        let Ok(slot) = slots.clone().try_acquire_owned() else {
            server.metrics.backpressure.fetch_add(1, Relaxed);
            continue;
        };
        let server = server.clone();
        tokio::spawn(async move {
            let _slot = slot;
            if server.session(tcp).await.is_err() {
                server.metrics.failures.fetch_add(1, Relaxed);
            }
        });
    }
}
