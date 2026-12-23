//! Live verification for Flowra's replicated lightweight blob store.
//!
//! Each test starts three real `flowra-blob-node` processes on loopback
//! fixture ports with separate data directories. Run explicitly:
//! `cargo test -p flowra-blob --test blob_live -- --ignored --test-threads=1`.

use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use flowra_blob::{BlobClusterConfig, BlobClusterStore};
use flowra_store::{ObjectKind, ObjectStore, PutStatus, RetryPolicy, StoreError, sha256_hex};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::process::{Child, Command};

static NONCE: AtomicU64 = AtomicU64::new(1);

fn unique_token() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    sha256_hex(
        format!(
            "flowra-blob-test-token-{nanos}-{}",
            NONCE.fetch_add(1, Ordering::Relaxed)
        )
        .as_bytes(),
    )
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn unique_payload(label: &str, size: usize) -> Vec<u8> {
    let seed = unique_token();
    let mut bytes = Vec::with_capacity(size);
    let mut counter = 0u64;
    while bytes.len() < size {
        bytes.extend_from_slice(
            sha256_hex(format!("{label}:{seed}:{counter}").as_bytes()).as_bytes(),
        );
        counter += 1;
    }
    bytes.truncate(size);
    bytes
}

struct NodeProcess {
    child: Child,
    port: u16,
    data_dir: PathBuf,
}

impl NodeProcess {
    async fn start(port: u16, data_dir: PathBuf, token: &str, max_object_bytes: u64) -> Self {
        let child = spawn(port, &data_dir, token, max_object_bytes)
            .await
            .expect("spawn flowra-blob-node");
        let node = Self {
            child,
            port,
            data_dir,
        };
        wait_ready(port).await;
        node
    }

    async fn stop(&mut self) {
        let _ = self.child.kill().await;
        let _ = self.child.wait().await;
    }

    async fn restart(&mut self, token: &str, max_object_bytes: u64) {
        let child = spawn(self.port, &self.data_dir, token, max_object_bytes)
            .await
            .expect("restart flowra-blob-node");
        self.child = child;
        wait_ready(self.port).await;
    }

    fn endpoint(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }

    fn object_path(&self, kind: ObjectKind, digest: &str) -> PathBuf {
        self.data_dir
            .join("objects")
            .join("v1")
            .join(kind.as_str())
            .join(digest)
    }
}

async fn spawn(
    port: u16,
    data_dir: &Path,
    token: &str,
    max_object_bytes: u64,
) -> std::io::Result<Child> {
    tokio::fs::create_dir_all(data_dir).await?;
    Command::new(env!("CARGO_BIN_EXE_flowra-blob-node"))
        .env("FLOWRA_BLOB_BIND", format!("127.0.0.1:{port}"))
        .env("FLOWRA_BLOB_DATA_DIR", data_dir)
        .env("FLOWRA_BLOB_TOKEN", token)
        .env("FLOWRA_BLOB_MAX_OBJECT_BYTES", max_object_bytes.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
}

async fn wait_ready(port: u16) {
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if TcpStream::connect(addr).await.is_ok() {
            return;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("flowra-blob-node on port {port} did not become ready");
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

struct Fixture {
    nodes: Vec<NodeProcess>,
    store: BlobClusterStore,
    token: String,
    _tempdir: tempfile::TempDir,
}

impl Fixture {
    async fn start() -> Self {
        let token = unique_token();
        let tempdir = tempfile::tempdir().unwrap();
        let mut nodes = Vec::new();
        for index in 0..3 {
            let port = free_port();
            let data_dir = tempdir.path().join(format!("node-{index}"));
            nodes.push(NodeProcess::start(port, data_dir, &token, 8 * 1024 * 1024).await);
        }
        let endpoints: Vec<String> = nodes.iter().map(NodeProcess::endpoint).collect();
        let mut config = BlobClusterConfig::new(endpoints, &token);
        config.allow_insecure_http = true;
        config.max_object_bytes = 8 * 1024 * 1024;
        config.retry = RetryPolicy {
            max_attempts: 3,
            base_delay_ms: 15,
            max_delay_ms: 80,
        };
        let store = BlobClusterStore::new(config).unwrap();
        Self {
            nodes,
            store,
            token,
            _tempdir: tempdir,
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "starts three real flowra-blob-node processes"]
async fn blob_cluster_quorum_failover_restart_and_replica_tolerance() {
    let mut fixture = Fixture::start().await;
    let store = &fixture.store;

    let small = unique_payload("blob-small", 128 * 1024);
    let digest = sha256_hex(&small);
    let created = store.put(ObjectKind::Snapshot, &small).await.unwrap();
    assert_eq!(created.status, PutStatus::Created);
    assert_eq!(created.info.digest, digest);
    let duplicate = store.put(ObjectKind::Snapshot, &small).await.unwrap();
    assert_eq!(duplicate.status, PutStatus::AlreadyPresent);
    assert_eq!(
        store.get(ObjectKind::Snapshot, &digest).await.unwrap(),
        small
    );
    let info = store
        .head(ObjectKind::Snapshot, &digest)
        .await
        .unwrap()
        .expect("head after put");
    assert_eq!(info.size, small.len() as u64);
    for node in &fixture.nodes {
        assert_eq!(
            tokio::fs::read(node.object_path(ObjectKind::Snapshot, &digest))
                .await
                .unwrap(),
            small
        );
    }
    // The same bytes under another kind are a distinct object.
    let other = store.put(ObjectKind::Checkpoint, &small).await.unwrap();
    assert_eq!(other.status, PutStatus::Created);
    assert!(matches!(
        store.get(ObjectKind::LogShard, &digest).await,
        Err(StoreError::NotFound(_))
    ));
    assert!(matches!(
        store.get(ObjectKind::Snapshot, "bad-digest").await,
        Err(StoreError::InvalidInput(_))
    ));

    // Concurrent duplicate puts converge to a verified object; every
    // successful writer saw a quorum, and a later put is AlreadyPresent.
    let race = unique_payload("blob-race", 64 * 1024);
    let race_digest = sha256_hex(&race);
    let (left, right) = tokio::join!(
        store.put(ObjectKind::LogShard, &race),
        store.put(ObjectKind::LogShard, &race)
    );
    assert!(left.is_ok(), "{left:?}");
    assert!(right.is_ok(), "{right:?}");
    assert_eq!(
        store.get(ObjectKind::LogShard, &race_digest).await.unwrap(),
        race
    );
    assert_eq!(
        store.put(ObjectKind::LogShard, &race).await.unwrap().status,
        PutStatus::AlreadyPresent
    );

    // Stop one replica: quorum writes and reads still succeed on the
    // remaining two. Restarting the node brings all three back.
    fixture.nodes[1].stop().await;
    let quorum_payload = unique_payload("blob-quorum", 96 * 1024);
    let quorum_digest = sha256_hex(&quorum_payload);
    let quorum_put = store
        .put(ObjectKind::Snapshot, &quorum_payload)
        .await
        .unwrap();
    assert_eq!(quorum_put.status, PutStatus::Created);
    assert_eq!(
        store
            .get(ObjectKind::Snapshot, &quorum_digest)
            .await
            .unwrap(),
        quorum_payload
    );
    assert!(
        store
            .head(ObjectKind::Snapshot, &quorum_digest)
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        !fixture.nodes[1]
            .object_path(ObjectKind::Snapshot, &quorum_digest)
            .exists()
    );
    fixture.nodes[1]
        .restart(&fixture.token, 8 * 1024 * 1024)
        .await;
    assert_eq!(
        store
            .get(ObjectKind::Snapshot, &quorum_digest)
            .await
            .unwrap(),
        quorum_payload
    );

    // A later write reaches all three replicas; corrupting one replica's
    // file leaves quorum reads intact, while a second loss makes reads fail
    // closed instead of returning bytes from below quorum.
    let tolerant = unique_payload("blob-tolerant", 80 * 1024);
    let tolerant_digest = sha256_hex(&tolerant);
    store.put(ObjectKind::Snapshot, &tolerant).await.unwrap();
    for node in &fixture.nodes {
        assert!(
            node.object_path(ObjectKind::Snapshot, &tolerant_digest)
                .exists()
        );
    }
    tokio::fs::write(
        fixture.nodes[2].object_path(ObjectKind::Snapshot, &tolerant_digest),
        b"corrupted replica bytes",
    )
    .await
    .unwrap();
    assert_eq!(
        store
            .get(ObjectKind::Snapshot, &tolerant_digest)
            .await
            .unwrap(),
        tolerant
    );
    fixture.nodes[0].stop().await;
    let error = store
        .get(ObjectKind::Snapshot, &tolerant_digest)
        .await
        .unwrap_err();
    assert!(matches!(error, StoreError::Corrupt(_)), "{error:?}");
    fixture.nodes[1].stop().await;

    // A write with only one live node cannot reach write quorum; it must
    // fail and the unpublished object must not be returned as data.
    let unreplicated = unique_payload("blob-unreplicated", 32 * 1024);
    let unreplicated_digest = sha256_hex(&unreplicated);
    let error = store
        .put(ObjectKind::Snapshot, &unreplicated)
        .await
        .unwrap_err();
    assert!(matches!(error, StoreError::Unavailable(_)), "{error:?}");
    let error = store
        .get(ObjectKind::Snapshot, &unreplicated_digest)
        .await
        .unwrap_err();
    assert!(matches!(error, StoreError::Unavailable(_)), "{error:?}");

    // Restart node 0 and node 1; node 2 is corrupt for `tolerant` but still
    // valid for `unreplicated`. The unpublished object now has one valid and
    // two missing replicas, so it remains below read quorum until retried.
    fixture.nodes[0]
        .restart(&fixture.token, 8 * 1024 * 1024)
        .await;
    fixture.nodes[1]
        .restart(&fixture.token, 8 * 1024 * 1024)
        .await;
    let error = store
        .get(ObjectKind::Snapshot, &unreplicated_digest)
        .await
        .unwrap_err();
    assert!(matches!(error, StoreError::Unavailable(_)), "{error:?}");
    let retried = store
        .put(ObjectKind::Snapshot, &unreplicated)
        .await
        .unwrap();
    assert_eq!(retried.status, PutStatus::Created);
    assert_eq!(
        store
            .get(ObjectKind::Snapshot, &unreplicated_digest)
            .await
            .unwrap(),
        unreplicated
    );

    // Full process restart retains committed objects on disk.
    for node in &mut fixture.nodes {
        node.stop().await;
    }
    for node in &mut fixture.nodes {
        node.restart(&fixture.token, 8 * 1024 * 1024).await;
    }
    assert_eq!(
        store
            .get(ObjectKind::Snapshot, &tolerant_digest)
            .await
            .unwrap(),
        tolerant
    );
    assert_eq!(
        store
            .get(ObjectKind::Snapshot, &quorum_digest)
            .await
            .unwrap(),
        quorum_payload
    );
    for node in &mut fixture.nodes {
        node.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "starts three real flowra-blob-node processes"]
async fn blob_node_auth_version_partial_upload_and_partial_put_are_rejected() {
    let mut fixture = Fixture::start().await;
    let store = &fixture.store;
    let node_url = fixture.nodes[0].endpoint();
    let token = fixture.token.clone();

    // Unauthenticated and wrong-schema requests are rejected.
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    let payload = unique_payload("blob-auth", 4096);
    let digest = sha256_hex(&payload);
    let url = format!("{node_url}/v1/objects/snapshot/{digest}");
    let unauthorized = client
        .put(&url)
        .header("x-flowra-schema", "1")
        .header("authorization", "Bearer wrong-token-wrong-token")
        .body(payload.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(unauthorized.status().as_u16(), 401);
    let unsupported = client
        .put(&url)
        .header("x-flowra-schema", "99")
        .header("authorization", format!("Bearer {token}"))
        .body(payload.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(unsupported.status().as_u16(), 412);

    // Simulate a client that dies mid-upload: headers announce a body that
    // never arrives. No final object (or visible temp) may appear.
    let full_digest = sha256_hex(&payload);
    let mut stream = TcpStream::connect(("127.0.0.1", fixture.nodes[0].port))
        .await
        .unwrap();
    let headers = format!(
        "PUT /v1/objects/snapshot/{full_digest} HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {token}\r\nx-flowra-schema: 1\r\nContent-Type: application/octet-stream\r\nContent-Length: {}\r\n\r\n",
        payload.len()
    );
    stream.write_all(headers.as_bytes()).await.unwrap();
    stream.write_all(&payload[..32]).await.unwrap();
    drop(stream);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !fixture.nodes[0]
            .object_path(ObjectKind::Snapshot, &full_digest)
            .exists()
    );
    assert!(matches!(
        store.get(ObjectKind::Snapshot, &full_digest).await,
        Err(StoreError::NotFound(_))
    ));
    // A subsequent normal write succeeds.
    assert_eq!(
        store
            .put(ObjectKind::Snapshot, &payload)
            .await
            .unwrap()
            .status,
        PutStatus::Created
    );
    let info = store
        .head(ObjectKind::Snapshot, &full_digest)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(info.size, payload.len() as u64);

    // Kill two of three nodes: a put still succeeds on one node at the
    // protocol level but cannot reach write quorum and must report an error,
    // while a healthy quorum read still requires two copies.
    fixture.nodes[1].stop().await;
    fixture.nodes[2].stop().await;
    let failed_payload = unique_payload("blob-failed-quorum", 2048);
    let failed_digest = sha256_hex(&failed_payload);
    let error = store
        .put(ObjectKind::Snapshot, &failed_payload)
        .await
        .unwrap_err();
    assert!(matches!(error, StoreError::Unavailable(_)), "{error:?}");
    // Only one replica may hold it; reads must not return it as if published.
    let error = store
        .get(ObjectKind::Snapshot, &failed_digest)
        .await
        .unwrap_err();
    assert!(matches!(error, StoreError::Unavailable(_)), "{error:?}");
    fixture.nodes[1].restart(&token, 8 * 1024 * 1024).await;
    fixture.nodes[2].restart(&token, 8 * 1024 * 1024).await;
    for node in &mut fixture.nodes {
        node.stop().await;
    }
}
