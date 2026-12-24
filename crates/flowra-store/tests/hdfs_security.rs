//! Transport and credential regression tests with a disposable TLS endpoint.
//! This does not replace a Kerberos-secured HDFS acceptance run.
use base64::Engine;
use flowra_store::{
    HdfsConfig, HdfsCredentials, HdfsObjectStore, KerberosSpnego, ObjectKind, ObjectStore,
    StoreError, sha256_hex,
};
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_rustls::{
    TlsAcceptor,
    rustls::{ServerConfig, crypto::aws_lc_rs, pki_types::PrivatePkcs8KeyDer},
};

struct Ticket;
#[async_trait::async_trait]
impl KerberosSpnego for Ticket {
    async fn negotiate(&self, hostname: &str) -> Result<String, StoreError> {
        assert_eq!(hostname, "127.0.0.1");
        Ok("VGVzdA==".into())
    }
}

#[tokio::test]
async fn https_rotates_rejects_expired_credentials_and_never_downgrades() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("https://{}", listener.local_addr().unwrap());
    let cert = rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_owned()]).unwrap();
    let ca = format!(
        "-----BEGIN CERTIFICATE-----\n{}\n-----END CERTIFICATE-----\n",
        base64::engine::general_purpose::STANDARD.encode(cert.cert.der())
    );
    let cfg = ServerConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![cert.cert.der().clone()],
            PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der()).into(),
        )
        .unwrap();
    let tls = TlsAcceptor::from(Arc::new(cfg));
    let server = tokio::spawn(async move {
        let (s, _) = listener.accept().await.unwrap();
        assert!(tls.accept(s).await.is_err());
        for expected in [
            "delegation=first",
            "delegation=second",
            "authorization: Negotiate VGVzdA==",
        ] {
            let (s, _) = listener.accept().await.unwrap();
            let mut s = tls.accept(s).await.unwrap();
            let mut buf = vec![0; 4096];
            let n = s.read(&mut buf).await.unwrap();
            let request = std::str::from_utf8(&buf[..n]).unwrap();
            assert!(request.contains(expected));
            assert!(!request.contains("user.name"));
            s.write_all(
                b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            )
            .await
            .unwrap();
            s.shutdown().await.unwrap();
        }
    });
    let exp = SystemTime::now() + Duration::from_secs(60);
    let creds = HdfsCredentials::new("first".into(), exp).unwrap();
    let mut c = HdfsConfig::new(&origin, "/test", "fixture");
    c.retry.max_attempts = 1;
    c.delegation = Some(creds.clone());
    c.datanode_origins.push(origin);
    let k = ObjectKind::Snapshot;
    let d = sha256_hex(b"test");
    assert!(
        HdfsObjectStore::new(c.clone())
            .unwrap()
            .head(k, &d)
            .await
            .is_err()
    );
    c.ca_cert_pem = Some(ca);
    let store = HdfsObjectStore::new(c.clone()).unwrap();
    assert_eq!(store.head(k, &d).await.unwrap(), None);
    assert!(
        creds
            .rotate("expired".into(), SystemTime::UNIX_EPOCH)
            .is_err()
    );
    creds.rotate("second".into(), exp).unwrap();
    assert_eq!(store.head(k, &d).await.unwrap(), None);
    creds.revoke().unwrap();
    assert!(store.head(k, &d).await.is_err());
    assert!(!format!("{store:?}").contains("second"));
    c.delegation = None;
    c.spnego = Some(Arc::new(Ticket));
    assert_eq!(
        HdfsObjectStore::new(c).unwrap().head(k, &d).await.unwrap(),
        None
    );
    server.await.unwrap();
}

#[cfg(all(feature = "kerberos", target_os = "linux"))]
#[tokio::test]
#[ignore = "requires scripts/test_p02a_kerberos.sh disposable MIT KDC"]
async fn genuine_kerberos_ticket_is_accepted_by_the_http_service() {
    use flowra_store::hdfs::SystemKerberos;
    use libgssapi::context::{SecurityContext, ServerCtx};
    assert_eq!(std::env::var("FLOWRA_TEST_KDC").as_deref(), Ok("isolated"));
    let ticket = SystemKerberos
        .negotiate("namenode.flowra.test")
        .await
        .unwrap();
    let mut server = ServerCtx::new(None);
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(ticket)
        .unwrap();
    server.step(&bytes, None).unwrap();
    assert!(server.is_complete());
    assert_eq!(
        server.source_name().unwrap().to_string(),
        "flowra@FLOWRA.TEST"
    );
    assert!(
        SystemKerberos
            .negotiate("unknown.flowra.test")
            .await
            .is_err()
    );
}

#[cfg(all(feature = "kerberos", target_os = "linux"))]
#[tokio::test]
#[ignore = "requires disposable KDC + HTTPS Hadoop"]
async fn secured_hadoop() {
    use flowra_store::hdfs::SystemKerberos;
    assert_eq!(std::env::var("FLOWRA_TEST_KDC").as_deref(), Ok("isolated"));
    let port = std::env::var("FLOWRA_TEST_DN").unwrap();
    let mut c = HdfsConfig::new(
        std::env::var("FLOWRA_TEST_NN").unwrap(),
        "/flowra",
        "flowra",
    );
    c.spnego = Some(Arc::new(SystemKerberos));
    c.datanode_origins = vec![
        format!("https://localhost:{port}"),
        format!("https://127.0.0.1:{port}"),
    ];
    c.ca_cert_pem =
        Some(std::fs::read_to_string(std::env::var("FLOWRA_TEST_CA").unwrap()).unwrap());
    let store = HdfsObjectStore::new(c).unwrap();
    let kind = ObjectKind::Checkpoint;
    let payload = b"secure-test-checkpoint";
    let outcome = store.put(kind, payload).await.unwrap();
    assert_eq!(outcome.status, flowra_store::PutStatus::Created);
    assert_eq!(
        store.get(kind, &outcome.info.digest).await.unwrap(),
        payload
    );
    assert_eq!(
        store.put(kind, payload).await.unwrap().status,
        flowra_store::PutStatus::AlreadyPresent
    );
}
