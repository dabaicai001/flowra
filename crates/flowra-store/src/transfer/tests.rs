use super::*;
use flowra_security::pki::PkiStore;
use serde_json::json;
use std::{fs, sync::Arc};
use tokio::{
    net::{TcpListener, TcpStream},
    time::timeout,
};
use tokio_rustls::TlsConnector;

struct Fixture {
    _dir: tempfile::TempDir,
    pki: PkiStore,
    addr: SocketAddr,
    metrics: Arc<Metrics>,
    server: tokio::task::JoinHandle<()>,
}

impl Fixture {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut pki = PkiStore::init(&dir.path().join("pki"), "FRT1 fixture", 3600).unwrap();
        let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = socket.local_addr().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut peers = json!({});
        for (node, address) in [("data-a", addr), ("data-b", peer.local_addr().unwrap())] {
            let dns = format!("{node}.example.test");
            let leaf = pki
                .issue_node(
                    node,
                    NodeRole::Worker,
                    std::slice::from_ref(&dns),
                    &[],
                    3600,
                )
                .unwrap();
            peers[node] =
                json!({"address": address, "serverName": dns, "trust": leaf.trust_bundle_file});
        }
        for node in ["data-a", "data-b"] {
            let leaf = &pki.node(node).unwrap().active;
            let config = json!({
                "node":node, "peers":peers, "ca":"ca-bundle.pem",
                "key":leaf.key_file, "certificate":leaf.cert_file, "revocations":"pki.json",
                "cacheBytes":65536, "inFlightBytes":65536, "timeoutMs":1500,
            });
            fs::write(pki.dir().join(node), config.to_string()).unwrap();
        }
        let path = pki.dir().join("data-a");
        assert!(Config::load(&path, Mode::Production).is_err());
        let config = Config::load(&path, Mode::Development).unwrap();
        let metrics = Arc::new(Metrics::default());
        let server = tokio::spawn(serve(config, socket, metrics.clone()));
        Self {
            _dir: dir,
            pki,
            addr,
            metrics,
            server,
        }
    }

    fn config(&self, node: &str) -> Config {
        Config::load(&self.pki.dir().join(node), Mode::Development).unwrap()
    }

    async fn stream(&self, node: &str) -> tokio_rustls::client::TlsStream<TcpStream> {
        let cfg = self.config(node);
        let tls =
            transport::client_config(&cfg.ca, Some(&cfg.certificate), Some(&cfg.key)).unwrap();
        TlsConnector::from(Arc::new(tls))
            .connect(
                transport::server_name("data-a.example.test").unwrap(),
                TcpStream::connect(self.addr).await.unwrap(),
            )
            .await
            .unwrap()
    }

    async fn until(&self, name: &str, count: u64) {
        timeout(Duration::from_secs(5), async {
            while self.metrics.snapshot()[name].as_u64().unwrap() < count {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort()
    }
}

fn header(sequence: u32, op: u8, bytes: &[u8], size: u32) -> Vec<u8> {
    let key = Key::new(ObjectKind::Snapshot, &crate::sha256_hex(bytes)).unwrap();
    [
        MAGIC.as_slice(),
        &sequence.to_be_bytes(),
        &[op],
        &key.0,
        &size.to_be_bytes(),
    ]
    .concat()
}

#[tokio::test]
async fn cross_worker_tls_reuses_ordered_connections_and_evicts() {
    let mut f = Fixture::new().await;
    let source = Client::new(f.config("data-a"));
    let target = Client::new(f.config("data-b"));
    let kind = ObjectKind::Snapshot;
    let block = vec![7; 65536];
    let digest = crate::sha256_hex(&block);
    source.publish(kind, &digest, &block).await;
    assert_eq!(
        target.fetch("data-a", kind, &digest).await.as_ref(),
        Some(&block)
    );
    assert_eq!(
        target.fetch("data-a", ObjectKind::LogShard, &digest).await,
        None
    );
    let next = crate::sha256_hex(b"new");
    source.publish(kind, &next, b"new").await;
    assert_eq!(target.fetch("data-a", kind, &digest).await, None);
    assert_eq!(target.fetch("data-a", kind, &next).await.unwrap(), b"new");
    f.until("remoteHits", 2).await;
    let status = f.metrics.snapshot();
    assert_eq!(status["remoteBytes"], 65539);
    assert_eq!(status["evictions"], 1);
    assert_eq!(status["cacheBytes"], 3);
    assert_eq!(status["peakInFlightBytes"], 65536);
    assert_eq!(target.fetch("unconfigured", kind, &next).await, None);
    let mut wrong = f.config("data-b");
    wrong.peers.get_mut("data-a").unwrap().server_name = "data-b.example.test".into();
    assert_eq!(Client::new(wrong).fetch("data-a", kind, &next).await, None);
    let trusted = Client::new(f.config("data-b"));
    f.pki.revoke_node("data-b").unwrap();
    assert_eq!(trusted.fetch("data-a", kind, &next).await, None);
    assert_eq!(f.config("data-a").node(), "data-a");
    assert!(Config::load(&f.pki.dir().join("data-b"), Mode::Development).is_err());
}

#[tokio::test]
async fn rejects_out_of_order_oversized_remote_publish_and_corrupt_payload() {
    let f = Fixture::new().await;
    for (node, sequence, op, size) in [
        ("data-a", 2, GET, 0),
        ("data-b", 1, PUT, 1),
        ("data-a", 1, PUT, 65537),
        ("data-a", 1, GET, 4),
        ("data-a", 1, 9, 1),
    ] {
        let mut stream = f.stream(node).await;
        stream
            .write_all(&header(sequence, op, b"a", size))
            .await
            .unwrap();
        assert!(response(&mut stream, sequence).await.is_err());
    }
    let mut stream = f.stream("data-a").await;
    stream.write_all(&header(1, PUT, b"a", 1)).await.unwrap();
    assert_eq!(response(&mut stream, 1).await.unwrap(), (READY, 1));
    stream.write_all(b"b").await.unwrap();
    assert!(response(&mut stream, 1).await.is_err());
    f.until("failures", 6).await;
    assert_eq!(f.metrics.snapshot()["cacheBytes"], 0);
    assert_eq!(f.metrics.snapshot()["inFlightBytes"], 0);
}

#[tokio::test]
async fn stalled_reader_holds_one_window_until_deadline() {
    let f = Fixture::new().await;
    let data = vec![10; 65536];
    let digest = crate::sha256_hex(&data);
    let source = Client::new(f.config("data-a"));
    source.publish(ObjectKind::Snapshot, &digest, &data).await;
    let mut slow = f.stream("data-b").await;
    slow.write_all(&header(1, GET, &data, 0)).await.unwrap();
    assert_eq!(response(&mut slow, 1).await.unwrap(), (OK, 65536));
    // Do not acknowledge the first read. A second upload must not receive
    // credit until the reader's deadline has released the entire window.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let mut waiting = f.stream("data-a").await;
    waiting.write_all(&header(1, PUT, b"x", 1)).await.unwrap();
    f.until("backpressure", 1).await;
    assert_eq!(f.metrics.snapshot()["inFlightBytes"], 65536);
    assert_eq!(response(&mut waiting, 1).await.unwrap(), (READY, 1));
    waiting.write_all(b"x").await.unwrap();
    assert_eq!(response(&mut waiting, 1).await.unwrap(), (OK, 1));
    f.until("failures", 1).await;
    assert_eq!(f.metrics.snapshot()["peakInFlightBytes"], 65536);
    assert_eq!(f.metrics.snapshot()["remoteHits"], 0);
    assert_eq!(f.metrics.snapshot()["publishedBytes"], 65537);
}
