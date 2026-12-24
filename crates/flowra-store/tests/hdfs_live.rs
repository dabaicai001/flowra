//! Live verification for the WebHDFS immutable object adapter.
//!
//! Requires a real HDFS NameNode + DataNode reachable at
//! `FLOWRA_P02A_HDFS_NAMENODE` (for example the disposable Apache Hadoop
//! 3.3.6 container started by `scripts/test_p02a_backends.py`). Run with:
//! `cargo test -p flowra-store --test hdfs_live -- --ignored --test-threads=1`.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use flowra_store::{
    HdfsConfig, HdfsObjectStore, ObjectKind, ObjectStore, PutStatus, RetryPolicy, StoreError,
    sha256_hex,
};
use reqwest::{Method, Url};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

static COUNTER: AtomicU64 = AtomicU64::new(1);

fn require_env(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is required for HDFS live tests"))
}

fn unique_suffix() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{nanos:x}{:x}", COUNTER.fetch_add(1, Ordering::Relaxed))
}

fn unique_payload(label: &str, size: usize) -> Vec<u8> {
    let seed = unique_suffix();
    let mut bytes = Vec::with_capacity(size + 64);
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

fn config_for(namenode: &str, base_path: &str) -> HdfsConfig {
    let user = std::env::var("FLOWRA_P02A_HDFS_USER").unwrap_or_else(|_| "flowra".to_string());
    let mut config = HdfsConfig::new(namenode, base_path, user);
    config.allow_insecure_http = namenode.starts_with("http://");
    config.max_object_bytes = 64 * 1024 * 1024;
    config.request_timeout_ms = 20_000;
    config.retry = RetryPolicy {
        max_attempts: 4,
        base_delay_ms: 15,
        max_delay_ms: 100,
    };
    config
}

fn live_config(label: &str) -> HdfsConfig {
    let namenode = require_env("FLOWRA_P02A_HDFS_NAMENODE");
    let base = format!("/flowra-p02a-{label}-{}", unique_suffix());
    config_for(&namenode, &base)
}

// ---------------------------------------------------------------------------
// Raw WebHDFS helpers used to simulate external corruption/staging leftovers.
// ---------------------------------------------------------------------------

async fn raw_create(
    client: &reqwest::Client,
    namenode: &str,
    path: &str,
    overwrite: bool,
    bytes: &[u8],
) -> reqwest::Response {
    let user = std::env::var("FLOWRA_P02A_HDFS_USER").unwrap_or_else(|_| "flowra".to_string());
    let mut url = Url::parse(&format!(
        "{}/webhdfs/v1{}",
        namenode.trim_end_matches('/'),
        path
    ))
    .unwrap();
    url.query_pairs_mut()
        .append_pair("op", "CREATE")
        .append_pair("overwrite", if overwrite { "true" } else { "false" })
        .append_pair("createparent", "true")
        .append_pair("user.name", &user);
    let first = client
        .request(Method::PUT, url)
        .send()
        .await
        .expect("raw WebHDFS CREATE first step");
    if first.status().is_redirection() {
        let location = first
            .headers()
            .get(reqwest::header::LOCATION)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        client
            .request(Method::PUT, location)
            .body(bytes.to_vec())
            .send()
            .await
            .expect("raw WebHDFS CREATE data step")
    } else {
        first
    }
}

async fn raw_delete(client: &reqwest::Client, namenode: &str, path: &str, recursive: bool) {
    let user = std::env::var("FLOWRA_P02A_HDFS_USER").unwrap_or_else(|_| "flowra".to_string());
    let mut url = Url::parse(&format!(
        "{}/webhdfs/v1{}",
        namenode.trim_end_matches('/'),
        path
    ))
    .unwrap();
    url.query_pairs_mut()
        .append_pair("op", "DELETE")
        .append_pair("recursive", if recursive { "true" } else { "false" })
        .append_pair("user.name", &user);
    let _ = client
        .request(Method::DELETE, url)
        .send()
        .await
        .expect("raw WebHDFS DELETE");
}

async fn raw_status(client: &reqwest::Client, namenode: &str, path: &str) -> u16 {
    let user = std::env::var("FLOWRA_P02A_HDFS_USER").unwrap_or_else(|_| "flowra".to_string());
    let mut url = Url::parse(&format!(
        "{}/webhdfs/v1{}",
        namenode.trim_end_matches('/'),
        path
    ))
    .unwrap();
    url.query_pairs_mut()
        .append_pair("op", "GETFILESTATUS")
        .append_pair("user.name", &user);
    client
        .get(url)
        .send()
        .await
        .expect("raw WebHDFS GETFILESTATUS")
        .status()
        .as_u16()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires real FLOWRA_P02A_HDFS_NAMENODE"]
async fn hdfs_objects_are_content_addressed_atomic_idempotent_and_verified() {
    let config = live_config("core");
    let namenode = config.namenode_url.clone();
    let store = HdfsObjectStore::new(config.clone()).unwrap();
    let raw = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();

    let small = unique_payload("hdfs-small", 64 * 1024 + 7);
    let digest = sha256_hex(&small);
    let created = store.put(ObjectKind::Snapshot, &small).await.unwrap();
    assert_eq!(created.status, PutStatus::Created);
    assert_eq!(created.info.digest, digest);
    assert_eq!(created.info.size, small.len() as u64);
    let duplicate = store.put(ObjectKind::Snapshot, &small).await.unwrap();
    assert_eq!(duplicate.status, PutStatus::AlreadyPresent);
    assert_eq!(
        store.get(ObjectKind::Snapshot, &digest).await.unwrap(),
        small
    );
    let head = store
        .head(ObjectKind::Snapshot, &digest)
        .await
        .unwrap()
        .expect("head after put");
    assert_eq!(head.size, small.len() as u64);
    assert_eq!(head.schema_version, 1);

    // Same bytes under another kind are a distinct object.
    let other = store.put(ObjectKind::Checkpoint, &small).await.unwrap();
    assert_eq!(other.status, PutStatus::Created);
    assert_eq!(
        store.get(ObjectKind::Checkpoint, &digest).await.unwrap(),
        small
    );
    assert!(matches!(
        store.get(ObjectKind::LogShard, &digest).await,
        Err(StoreError::NotFound(_))
    ));

    // Larger object exercises the real DataNode streaming path.
    let large = unique_payload("hdfs-large", 4 * 1024 * 1024 + 333);
    let large_digest = sha256_hex(&large);
    let large_created = store.put(ObjectKind::LogShard, &large).await.unwrap();
    assert_eq!(large_created.status, PutStatus::Created);
    assert_eq!(
        store
            .get(ObjectKind::LogShard, &large_digest)
            .await
            .unwrap(),
        large
    );

    // Concurrent duplicate writers: atomic rename lets one publish, while
    // the loser observes the existing verified object.
    let race = unique_payload("hdfs-race", 8192);
    let race_digest = sha256_hex(&race);
    let store = Arc::new(store);
    let (left, right) = tokio::join!(
        store.put(ObjectKind::PluginPackage, &race),
        store.put(ObjectKind::PluginPackage, &race)
    );
    let left = left.unwrap();
    let right = right.unwrap();
    let statuses = [left.status.clone(), right.status.clone()];
    let created_count = statuses
        .iter()
        .filter(|status| **status == PutStatus::Created)
        .count();
    let duplicate_count = statuses
        .iter()
        .filter(|status| **status == PutStatus::AlreadyPresent)
        .count();
    assert_eq!((created_count, duplicate_count), (1, 1));
    assert_eq!(
        store
            .get(ObjectKind::PluginPackage, &race_digest)
            .await
            .unwrap(),
        race
    );

    let missing = sha256_hex(unique_payload("hdfs-missing", 32).as_slice());
    assert!(matches!(
        store.get(ObjectKind::Snapshot, &missing).await,
        Err(StoreError::NotFound(_))
    ));
    assert!(
        store
            .head(ObjectKind::Snapshot, &missing)
            .await
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        store.get(ObjectKind::Snapshot, "not-a-digest").await,
        Err(StoreError::InvalidInput(_))
    ));

    // Leftover staging files from an interrupted writer are not visible as
    // objects and do not block a later atomic publish of the same digest.
    let staged = unique_payload("hdfs-staged", 2048);
    let staged_digest = sha256_hex(&staged);
    let staging = format!(
        "{}/objects/v1/_staging/orphan-{}",
        config.base_path,
        unique_suffix()
    );
    let response = raw_create(&raw, &namenode, &staging, false, b"partial orphan bytes").await;
    assert!(response.status().is_success(), "{}", response.status());
    assert!(matches!(
        store.get(ObjectKind::Snapshot, &staged_digest).await,
        Err(StoreError::NotFound(_))
    ));
    assert_eq!(
        store
            .put(ObjectKind::Snapshot, &staged)
            .await
            .unwrap()
            .status,
        PutStatus::Created
    );
    assert_eq!(
        store
            .get(ObjectKind::Snapshot, &staged_digest)
            .await
            .unwrap(),
        staged
    );
    raw_delete(&raw, &namenode, &staging, false).await;

    // Corrupt an object at its final path via an external raw HDFS writer:
    // the adapter refuses to return it. Removing the corrupt copy allows a
    // verified re-publish; the existing wrong bytes were never overwritten.
    let target = unique_payload("hdfs-corrupt", 4096);
    let target_digest = sha256_hex(&target);
    store.put(ObjectKind::Snapshot, &target).await.unwrap();
    let final_path = format!("{}/objects/v1/snapshot/{target_digest}", config.base_path);
    raw_delete(&raw, &namenode, &final_path, false).await;
    let tampered = raw_create(&raw, &namenode, &final_path, true, b"tampered object bytes").await;
    assert!(tampered.status().is_success(), "{}", tampered.status());
    let error = store
        .get(ObjectKind::Snapshot, &target_digest)
        .await
        .unwrap_err();
    assert!(matches!(error, StoreError::Corrupt(_)), "{error:?}");
    // A put refuses to publish over an existing unverified destination.
    assert!(matches!(
        store.put(ObjectKind::Snapshot, &target).await,
        Err(StoreError::Corrupt(_)) | Err(StoreError::Conflict(_))
    ));
    raw_delete(&raw, &namenode, &final_path, false).await;
    assert_eq!(
        store
            .put(ObjectKind::Snapshot, &target)
            .await
            .unwrap()
            .status,
        PutStatus::Created
    );
    assert_eq!(
        store
            .get(ObjectKind::Snapshot, &target_digest)
            .await
            .unwrap(),
        target
    );

    raw_delete(&raw, &namenode, &config.base_path, true).await;
}

// ---------------------------------------------------------------------------
// Minimal loopback proxy in front of the real NameNode/DataNode for retry and
// failure injection.
// ---------------------------------------------------------------------------

struct ProxyState {
    nn_addr: SocketAddr,
    dn_target: Mutex<Option<String>>,
    open_503: AtomicUsize,
    rename_drop_once: AtomicBool,
    stage_put_drop_once: AtomicBool,
    open_faults: AtomicUsize,
    rename_faults: AtomicUsize,
    stage_faults: AtomicUsize,
}

struct HdfsProxy {
    nn_endpoint: String,
    state: Arc<ProxyState>,
    tasks: Vec<JoinHandle<()>>,
}

impl Drop for HdfsProxy {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

impl HdfsProxy {
    async fn start(namenode: &str) -> Self {
        let nn_url = Url::parse(namenode).unwrap();
        let nn_host = nn_url.host_str().unwrap();
        let nn_port = nn_url.port_or_known_default().unwrap();
        let nn_addr = tokio::net::lookup_host((nn_host, nn_port))
            .await
            .unwrap()
            .next()
            .unwrap();
        let nn_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let nn_proxy_addr = nn_listener.local_addr().unwrap();
        let dn_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dn_proxy_addr = dn_listener.local_addr().unwrap();
        let state = Arc::new(ProxyState {
            nn_addr,
            dn_target: Mutex::new(None),
            open_503: AtomicUsize::new(0),
            rename_drop_once: AtomicBool::new(false),
            stage_put_drop_once: AtomicBool::new(false),
            open_faults: AtomicUsize::new(0),
            rename_faults: AtomicUsize::new(0),
            stage_faults: AtomicUsize::new(0),
        });
        let nn_task = spawn_proxy_listener(
            nn_listener,
            Arc::clone(&state),
            ProxyKind::NameNode(dn_proxy_addr),
        );
        let dn_task = spawn_proxy_listener(dn_listener, Arc::clone(&state), ProxyKind::DataNode);
        Self {
            nn_endpoint: format!("http://{nn_proxy_addr}"),
            state,
            tasks: vec![nn_task, dn_task],
        }
    }
}

#[derive(Clone, Copy)]
enum ProxyKind {
    /// The name-node listener stores the address of the paired data-node
    /// forwarding listener so 307 Location headers can be redirected to it.
    NameNode(SocketAddr),
    DataNode,
}

fn spawn_proxy_listener(
    listener: TcpListener,
    state: Arc<ProxyState>,
    kind: ProxyKind,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let state = Arc::clone(&state);
            tokio::spawn(async move {
                let _ = handle_proxy(stream, state, kind).await;
            });
        }
    })
}

fn find_header_end(bytes: &[u8]) -> Option<usize> {
    bytes.windows(4).position(|window| window == b"\r\n\r\n")
}

fn header_value(head: &str, name: &str) -> Option<String> {
    head.lines().skip(1).find_map(|line| {
        let (key, value) = line.split_once(':')?;
        key.trim()
            .eq_ignore_ascii_case(name)
            .then(|| value.trim().to_string())
    })
}

async fn handle_proxy(
    mut client: TcpStream,
    state: Arc<ProxyState>,
    kind: ProxyKind,
) -> std::io::Result<()> {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 8192];
    let head_end = loop {
        if let Some(position) = find_header_end(&buffer) {
            break position + 4;
        }
        let read = client.read(&mut chunk).await?;
        if read == 0 {
            return Ok(());
        }
        buffer.extend_from_slice(&chunk[..read]);
        if buffer.len() > 2 * 1024 * 1024 {
            return Ok(());
        }
    };
    let head = String::from_utf8_lossy(&buffer[..head_end]).to_string();
    let content_length: usize = header_value(&head, "content-length")
        .and_then(|value| value.parse().ok())
        .unwrap_or(0);
    let total = head_end + content_length;
    while buffer.len() < total {
        let read = client.read(&mut chunk).await?;
        if read == 0 {
            return Ok(());
        }
        buffer.extend_from_slice(&chunk[..read]);
        if buffer.len() > 64 * 1024 * 1024 {
            return Ok(());
        }
    }
    let request_line = head.lines().next().unwrap_or_default();
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or_default().to_string();
    let target = parts.next().unwrap_or_default().to_string();
    let (path, query) = target
        .split_once('?')
        .map(|(path, query)| (path.to_string(), query.to_string()))
        .unwrap_or_else(|| (target.clone(), String::new()));

    let backend = match kind {
        ProxyKind::NameNode(_) => state.nn_addr,
        ProxyKind::DataNode => {
            let target = state.dn_target.lock().unwrap().clone();
            let Some(target) = target else {
                client
                    .write_all(b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .await?;
                return Ok(());
            };
            let (host, port) = target.rsplit_once(':').unwrap_or((&target, "80"));
            let port: u16 = port.parse().unwrap_or(80);
            let host = host.trim_start_matches('[').trim_end_matches(']');
            match tokio::net::lookup_host((host, port)).await {
                Ok(mut addresses) => match addresses.next() {
                    Some(address) => address,
                    None => return Ok(()),
                },
                Err(_) => return Ok(()),
            }
        }
    };

    if matches!(kind, ProxyKind::NameNode(_)) && method == "GET" && query.contains("op=OPEN") {
        let remaining = state.open_503.load(Ordering::SeqCst);
        if remaining > 0 {
            state.open_503.fetch_sub(1, Ordering::SeqCst);
            state.open_faults.fetch_add(1, Ordering::SeqCst);
            client
                .write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .await?;
            return Ok(());
        }
    }
    if matches!(kind, ProxyKind::NameNode(_))
        && method == "PUT"
        && query.contains("op=RENAME")
        && state.rename_drop_once.swap(false, Ordering::SeqCst)
    {
        drop_after_forward(&mut client, backend, &buffer).await?;
        state.rename_faults.fetch_add(1, Ordering::SeqCst);
        return Ok(());
    }
    if matches!(kind, ProxyKind::DataNode)
        && method == "PUT"
        && path.contains("_staging")
        && state.stage_put_drop_once.swap(false, Ordering::SeqCst)
    {
        drop_after_forward(&mut client, backend, &buffer).await?;
        state.stage_faults.fetch_add(1, Ordering::SeqCst);
        return Ok(());
    }

    let mut backend_stream = match TcpStream::connect(backend).await {
        Ok(stream) => stream,
        Err(error) => return Err(error),
    };
    let head_without_terminator = head.strip_suffix("\r\n\r\n").unwrap_or(&head);
    backend_stream
        .write_all(format!("{head_without_terminator}\r\nConnection: close\r\n\r\n").as_bytes())
        .await?;
    backend_stream.write_all(&buffer[head_end..total]).await?;
    backend_stream.flush().await?;
    let mut response = Vec::new();
    backend_stream.read_to_end(&mut response).await?;
    let response = if let ProxyKind::NameNode(dn_proxy_addr) = kind {
        rewrite_redirect_location(response, &state, dn_proxy_addr)
    } else {
        response
    };
    client.write_all(&response).await?;
    client.flush().await?;
    let _ = client.shutdown().await;
    Ok(())
}

async fn drop_after_forward(
    client: &mut TcpStream,
    backend: SocketAddr,
    request: &[u8],
) -> std::io::Result<()> {
    if let Ok(mut backend_stream) = TcpStream::connect(backend).await {
        if let Some(position) = find_header_end(request) {
            let head = String::from_utf8_lossy(&request[..position]).to_string();
            let forwarded = format!("{head}\r\nConnection: close\r\n\r\n");
            let _ = backend_stream.write_all(forwarded.as_bytes()).await;
            let _ = backend_stream.write_all(&request[position + 4..]).await;
            let _ = backend_stream.flush().await;
        }
        let mut sink = Vec::new();
        backend_stream.read_to_end(&mut sink).await?;
        let sink = sink
            .strip_prefix(b"HTTP/1.1 100 Continue\r\n\r\n")
            .unwrap_or(&sink);
        assert!(
            sink.starts_with(b"HTTP/1.1 2"),
            "injected response loss requires confirmed backend success: {:?}",
            String::from_utf8_lossy(sink).lines().next()
        );
        if request.windows(9).any(|part| part == b"op=RENAME") {
            assert!(String::from_utf8_lossy(sink).contains("true"));
        }
    } else {
        panic!("backend connection failed before response loss");
    }
    let _ = client.shutdown().await;
    Ok(())
}

fn rewrite_redirect_location(
    response: Vec<u8>,
    state: &ProxyState,
    dn_proxy_addr: SocketAddr,
) -> Vec<u8> {
    let Some(position) = find_header_end(&response) else {
        return response;
    };
    let head = String::from_utf8_lossy(&response[..position]).to_string();
    let body = &response[position + 4..];
    let mut rewritten = Vec::new();
    let mut lines = head.split("\r\n");
    if let Some(status) = lines.next() {
        rewritten.push(status.to_string());
    }
    for line in lines {
        if let Some((key, value)) = line.split_once(':')
            && key.trim().eq_ignore_ascii_case("location")
            && let Some(scheme_end) = value.trim().find("://")
        {
            let rest = &value.trim()[scheme_end + 3..];
            let (authority, path) = match rest.find('/') {
                Some(index) => (&rest[..index], &rest[index..]),
                None => (rest, "/"),
            };
            *state.dn_target.lock().unwrap() = Some(authority.to_string());
            rewritten.push(format!("Location: http://{dn_proxy_addr}{path}"));
            continue;
        }
        rewritten.push(line.to_string());
    }
    let mut output = rewritten.join("\r\n").into_bytes();
    output.extend_from_slice(b"\r\n\r\n");
    output.extend_from_slice(body);
    output
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires real FLOWRA_P02A_HDFS_NAMENODE"]
async fn hdfs_retries_transient_get_and_handles_lost_create_or_rename_responses() {
    let namenode = require_env("FLOWRA_P02A_HDFS_NAMENODE");
    let proxy = HdfsProxy::start(&namenode).await;
    let base = format!("/flowra-p02a-proxy-{}", unique_suffix());
    let config = config_for(&proxy.nn_endpoint, &base);
    let store = HdfsObjectStore::new(config.clone()).unwrap();
    let raw = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();

    // 1) Transient 503 on OPEN is retried inside the adapter.
    let first = unique_payload("hdfs-retry-get", 16 * 1024);
    let first_digest = sha256_hex(&first);
    proxy.state.open_503.store(1, Ordering::SeqCst);
    assert_eq!(
        store
            .put(ObjectKind::Snapshot, &first)
            .await
            .unwrap()
            .status,
        PutStatus::Created
    );
    assert_eq!(
        store
            .get(ObjectKind::Snapshot, &first_digest)
            .await
            .unwrap(),
        first
    );
    assert_eq!(proxy.state.open_faults.load(Ordering::SeqCst), 1);

    // 2) Lost staging-create response: the staging file was already written
    // on HDFS, but the final object must not become visible. The adapter
    // cleans its staging path (best-effort) and reports the failure; a
    // caller retry publishes the same content normally.
    let second = unique_payload("hdfs-lost-stage", 32 * 1024);
    let second_digest = sha256_hex(&second);
    proxy
        .state
        .stage_put_drop_once
        .store(true, Ordering::SeqCst);
    let error = store.put(ObjectKind::Snapshot, &second).await.unwrap_err();
    assert!(matches!(error, StoreError::Unavailable(_)), "{error:?}");
    assert_eq!(proxy.state.stage_faults.load(Ordering::SeqCst), 1);
    assert!(matches!(
        store.get(ObjectKind::Snapshot, &second_digest).await,
        Err(StoreError::NotFound(_))
    ));
    assert_eq!(
        raw_status(
            &raw,
            &namenode,
            &format!("{}/objects/v1/snapshot/{second_digest}", config.base_path)
        )
        .await,
        404
    );
    let retried = store.put(ObjectKind::Snapshot, &second).await.unwrap();
    assert_eq!(retried.status, PutStatus::Created);
    assert_eq!(
        store
            .get(ObjectKind::Snapshot, &second_digest)
            .await
            .unwrap(),
        second
    );

    // 3) Lost RENAME response: the rename actually happened on the
    // NameNode; the retry gets `false`, then the adapter verifies the
    // existing final object and reports AlreadyPresent without overwriting.
    let third = unique_payload("hdfs-lost-rename", 12 * 1024);
    let third_digest = sha256_hex(&third);
    proxy.state.rename_drop_once.store(true, Ordering::SeqCst);
    let outcome = store.put(ObjectKind::Snapshot, &third).await.unwrap();
    assert_eq!(outcome.status, PutStatus::AlreadyPresent);
    assert_eq!(proxy.state.rename_faults.load(Ordering::SeqCst), 1);
    assert_eq!(
        store
            .get(ObjectKind::Snapshot, &third_digest)
            .await
            .unwrap(),
        third
    );

    raw_delete(&raw, &namenode, &config.base_path, true).await;
}
