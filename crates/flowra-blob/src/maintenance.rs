//! Bounded scrub and collection. The authority must durably fence reuse
//! before returning true. Absence from an object listing is never a release.
use super::*;
use tokio::sync::watch;

#[async_trait]
pub trait BlobRetirement: Send + Sync {
    /// True only for a definitive, irreversible retirement with no active
    /// references, pending decisions, leases or retained recovery points.
    async fn retired(&self, kind: ObjectKind, digest: &str) -> Result<bool, StoreError>;
}
#[derive(Clone)]
pub struct BlobGc {
    token: String,
    authority: Arc<dyn BlobRetirement>,
}
impl BlobGc {
    pub fn new(token: String, authority: Arc<dyn BlobRetirement>) -> Result<Self, StoreError> {
        if !valid_secret(&token) {
            return Err(StoreError::Config("invalid GC credential".into()));
        }
        Ok(Self { token, authority })
    }
}
#[derive(Default, Debug, Clone, Copy)]
pub struct MaintenanceReport {
    pub inspected: u64,
    pub repaired: u64,
    pub collected: u64,
    pub retained: u64,
    pub failures: u64,
}

impl BlobClusterStore {
    /// Run an automatic scrub, retaining the join handle for cancellation.
    /// No queued ticks or overlapping passes if repairs take longer than the interval.
    pub fn start_maintenance(
        self: &Arc<Self>,
        interval: Duration,
        gc: Option<BlobGc>,
    ) -> Result<Maintenance, StoreError> {
        if !(1..=86400).contains(&interval.as_secs())
            || gc
                .as_ref()
                .is_some_and(|g| g.token == self.config.auth_token)
        {
            return Err(StoreError::Config(
                "invalid scrub interval or shared GC credential".into(),
            ));
        }
        let handle = tokio::runtime::Handle::try_current()
            .map_err(|_| StoreError::Config("maintenance requires a Tokio runtime".into()))?;
        let weak = Arc::downgrade(self);
        let (tx, reports) = watch::channel(MaintenanceReport::default());
        let task = handle.spawn(async move {
            while let Some(store) = weak.upgrade() {
                let report = store.maintain_once(gc.as_ref()).await;
                if tx.send(report).is_err() {
                    break;
                }
                drop(store);
                tokio::time::sleep(interval).await;
            }
        });
        Ok(Maintenance { task, reports })
    }
    /// Reports count entries per replica. A partial scan never authorizes GC.
    pub async fn maintain_once(&self, gc: Option<&BlobGc>) -> MaintenanceReport {
        let mut report = MaintenanceReport::default();
        for endpoint in &self.endpoints {
            if self.scan_node(endpoint, gc, &mut report).await.is_err() {
                report.failures += 1;
            }
        }
        report
    }
    async fn scan_node(
        &self,
        endpoint: &str,
        gc: Option<&BlobGc>,
        report: &mut MaintenanceReport,
    ) -> Result<(), StoreError> {
        let mut after = String::new();
        loop {
            let response = self
                .client
                .get(format!("{endpoint}/v1/inventory"))
                .bearer_auth(&self.config.auth_token)
                .header(TOKEN_HEADER, OBJECT_SCHEMA_VERSION)
                .header("x-flowra-after", &after)
                .send()
                .await
                .map_err(|_| StoreError::Unavailable("cannot fetch replica inventory".into()))?;
            if response.status() != StatusCode::OK || replica(&response).is_err() {
                return Err(StoreError::Unavailable("invalid replica inventory".into()));
            }
            let response = self
                .verify_response_schema(response)
                .map_err(|e| aggregate_errors("inventory", vec![e]))?;
            let page = bounded_text(response, 16384).await?;
            if page.is_empty() {
                return Ok(());
            }
            let invalid = || StoreError::Corrupt("invalid inventory entry".into());
            for line in page.lines() {
                let (key, revision) = line.split_once(' ').ok_or_else(invalid)?;
                let (kind, digest) = key.split_once('/').ok_or_else(invalid)?;
                let kind = ObjectKind::parse(kind).ok_or_else(invalid)?;
                validate_digest(digest)?;
                if key <= after.as_str()
                    || revision.len() != 32
                    || !revision.bytes().all(|b| b.is_ascii_hexdigit())
                {
                    return Err(invalid());
                }
                after = key.to_owned();
                report.inspected += 1;
                if let Some(gc) = gc {
                    match tokio::time::timeout(
                        Duration::from_millis(self.config.request_timeout_ms),
                        gc.authority.retired(kind, digest),
                    )
                    .await
                    {
                        Ok(Ok(true)) => {
                            let result = self
                                .client
                                .delete(format!("{endpoint}/v1/objects/{key}"))
                                .bearer_auth(&gc.token)
                                .header(TOKEN_HEADER, OBJECT_SCHEMA_VERSION)
                                .header("if-match", revision)
                                .send()
                                .await;
                            match result.map(|r| r.status()) {
                                Ok(StatusCode::NO_CONTENT) => report.collected += 1,
                                Ok(StatusCode::PRECONDITION_FAILED | StatusCode::NOT_FOUND) => {
                                    report.retained += 1
                                }
                                _ => report.failures += 1,
                            }
                            continue;
                        }
                        Ok(Ok(false)) => {}
                        _ => {
                            report.failures += 1;
                            continue;
                        }
                    }
                }
                match self.verified_read(kind, digest, true).await {
                    Ok((_, repairs)) => report.repaired += repairs,
                    Err(_) => report.failures += 1,
                }
            }
            if page.lines().count() < 128 {
                return Ok(());
            }
        }
    }
}
pub struct Maintenance {
    task: tokio::task::JoinHandle<()>,
    pub reports: watch::Receiver<MaintenanceReport>,
}
impl Drop for Maintenance {
    fn drop(&mut self) {
        self.task.abort();
    }
}
