//! Only for the disposable, plaintext HTTP RustFS fixture. Forward actual
//! signed requests unchanged except for HTTP connection lifetime. Never log
//! headers or bodies. Delay the backend's reply, or disconnect on a later PUT.
use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::{JoinHandle, JoinSet};

#[derive(Default, Clone, Copy)]
pub struct Stats {
    pub delay: bool,
    pub puts: u64,
    pub bytes: u64,
    pub pending: u64,
    pub peak: u64,
    pub wait_us: u64,
    pub held_us: u64,
    pub disconnects: u64,
    pub break_after: Option<u64>,
    pub failures: u64,
}

pub struct Relay {
    pub address: SocketAddr,
    pub stats: Arc<Mutex<Stats>>,
    task: JoinHandle<()>,
}

impl Drop for Relay {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Relay {
    pub async fn open(target: SocketAddr) -> Self {
        assert!(target.ip().is_loopback());
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let stats = Arc::new(Mutex::new(Stats::default()));
        let shared = stats.clone();
        let task = tokio::spawn(async move {
            let mut tasks = JoinSet::new();
            loop {
                while let Some(done) = tasks.try_join_next() {
                    done.unwrap();
                }
                let (socket, _) = listener.accept().await.unwrap();
                assert!(tasks.len() < 8, "too many concurrent storage requests");
                let state = shared.clone();
                tasks.spawn(async move {
                    if !matches!(
                        tokio::time::timeout(
                            Duration::from_secs(10),
                            forward(socket, target, &state)
                        )
                        .await,
                        Ok(Ok(()))
                    ) {
                        state.lock().unwrap().failures += 1;
                    }
                });
            }
        });
        Self {
            address,
            stats,
            task,
        }
    }

    pub fn sample(&self) -> Stats {
        assert!(!self.task.is_finished());
        let stats = *self.stats.lock().unwrap();
        assert_eq!(stats.failures, 0, "relay transport failure");
        stats
    }
}

async fn forward(
    mut client: TcpStream,
    target: SocketAddr,
    state: &Mutex<Stats>,
) -> io::Result<()> {
    const MAX_BODY: usize = 256 * 1024;
    let mut request = Vec::new();
    let mut buf = [0; 4096];
    let end = loop {
        let n = client.read(&mut buf).await?;
        if n == 0 || request.len() + n > 16384 {
            return Err(io::ErrorKind::InvalidData.into());
        }
        request.extend_from_slice(&buf[..n]);
        if let Some(pos) = request.windows(4).position(|v| v == b"\r\n\r\n") {
            break pos + 4;
        }
    };
    let header = std::str::from_utf8(&request[..end]).map_err(|_| io::ErrorKind::InvalidData)?;
    let put = header.starts_with("PUT ");
    if !(put || header.starts_with("GET ") || header.starts_with("HEAD ")) {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let len = header
        .lines()
        .find_map(|s| {
            let (name, value) = s.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().ok())
                .flatten()
        })
        .unwrap_or(0);
    if len > MAX_BODY || put != (len > 0) || request.len() > end + len {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let started = Instant::now();
    let (fail, delay) = if put {
        let mut s = state.lock().unwrap();
        s.pending += len as u64;
        s.peak = s.peak.max(s.pending);
        let fail = s.break_after.is_some_and(|n| s.puts >= n);
        (fail, s.delay)
    } else {
        (false, false)
    };
    let have = request.len();
    request.resize(end + len, 0);
    client.read_exact(&mut request[have..]).await?;
    if fail {
        let mut s = state.lock().unwrap();
        s.pending -= len as u64;
        s.disconnects += 1;
        return Ok(());
    }

    let mut upstream = TcpStream::connect(target).await?;
    upstream.write_all(&request[..end - 2]).await?;
    upstream.write_all(b"Connection: close\r\n\r\n").await?;
    upstream.write_all(&request[end..]).await?;
    let mut reply = Vec::new();
    let max_reply = MAX_BODY + 16_384;
    upstream
        .take(max_reply as u64)
        .read_to_end(&mut reply)
        .await?;
    if reply.is_empty() || reply.len() >= max_reply {
        return Err(io::ErrorKind::InvalidData.into());
    }
    if put {
        let hold = Instant::now();
        if delay {
            tokio::time::sleep(Duration::from_millis(180)).await;
        }
        let mut s = state.lock().unwrap();
        if delay {
            s.held_us += hold.elapsed().as_micros() as u64;
        }
        s.puts += 1;
        s.bytes += len as u64;
        s.wait_us += started.elapsed().as_micros() as u64;
        s.pending -= len as u64;
    }
    client.write_all(&reply).await
}
