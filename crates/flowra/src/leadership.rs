//! PostgreSQL is the election authority. Standbys have no listeners, scheduler
//! or sync controller. Only a fresh process can return after losing its epoch.
use flowra_store::PgMetadataStore;
use serde_json::{Value, json};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::runtime::Runtime;
use tokio::time::{sleep, timeout};

pub(crate) struct Candidate<'a> {
    pub node: &'a str,
    pub ttl_ms: u64,
    pub stopping: &'a AtomicBool,
}

pub(crate) struct Leader {
    pub writer: Arc<PgMetadataStore>,
    pub deadline: Deadline,
    epoch: i64,
    ttl_ms: u64,
    renewal: tokio::task::JoinHandle<()>,
}

#[derive(Clone)]
pub(crate) struct Deadline(Arc<Mutex<Instant>>);

impl Deadline {
    // A reply can extend a Worker's lease. Stop sending before that lease
    // would overlap the next term, even on resume after process suspension.
    pub fn check(&self) -> Result<(), &'static str> {
        if Instant::now() + crate::control::LEASE >= *self.0.lock().unwrap() {
            return Err("coordinator_lease_expiring");
        }
        Ok(())
    }
}

impl Candidate<'_> {
    pub fn elect(self, mut store: PgMetadataStore, runtime: &Runtime) -> Result<Leader, String> {
        let ttl = Duration::from_millis(self.ttl_ms);
        let mut waiting = false;
        let (epoch, expires) = loop {
            if self.stopping.load(Ordering::Acquire) {
                return Err("coordinator election stopped".into());
            }
            let start = Instant::now();
            let result = runtime
                .block_on(async { timeout(ttl / 3, store.try_lead(self.node, self.ttl_ms)).await })
                .map_err(|_| "coordinator election timed out")?
                .map_err(|e| e.to_string())?;
            if let Some(epoch) = result {
                break (epoch, start + ttl);
            }
            if !waiting {
                eprintln!(
                    "{}",
                    json!({"event":"coordinator_standby","node":self.node})
                );
                waiting = true;
            }
            std::thread::sleep(Duration::from_millis(
                400 + getrandom::u64().unwrap_or_default() % 200,
            ));
        };
        let deadline = Deadline(Arc::new(Mutex::new(expires)));
        deadline.check()?;
        let writer = Arc::new(store);
        let client = writer.clone();
        let limit = deadline.clone();
        let node = self.node.to_owned();
        let renewal = runtime.spawn(async move {
            loop {
                sleep(ttl / 6).await;
                let start = Instant::now();
                let reason = if limit.check().is_err() {
                    Some("deadline_before_renewal")
                } else {
                    match timeout(ttl / 4, client.renew_leadership()).await {
                        Err(_) => Some("renewal_timeout"),
                        Ok(Err(flowra_store::StoreError::Fenced(_))) => Some("fenced"),
                        Ok(Err(_)) => Some("storage_error"),
                        Ok(Ok(())) if limit.check().is_err() => Some("deadline_after_renewal"),
                        Ok(Ok(())) => None,
                    }
                };
                if let Some(reason) = reason {
                    // Do not queue a graceful shutdown behind blocked work.
                    // The supervisor starts a clean standby, never an old scheduler.
                    eprintln!(
                        "{}",
                        json!({"event":"coordinator_lease_lost","epoch":epoch,"node":node,
                            "reason":reason,"renewalMs":start.elapsed().as_millis(),
                            "timeoutMs":(ttl/4).as_millis()})
                    );
                    std::process::exit(1);
                }
                *limit.0.lock().unwrap() = start + ttl;
            }
        });
        eprintln!(
            "{}",
            json!({"event":"coordinator_elected","node":self.node,"epoch":epoch})
        );
        Ok(Leader {
            writer,
            deadline,
            epoch,
            ttl_ms: self.ttl_ms,
            renewal,
        })
    }
}

impl Leader {
    pub fn summary(&self) -> Value {
        json!({"role":"leader","epoch":self.epoch,"leaseMs":self.ttl_ms})
    }

    pub async fn resign(&self) -> Result<(), String> {
        self.renewal.abort();
        timeout(Duration::from_secs(2), self.writer.release_leadership())
            .await
            .map_err(|_| "coordinator release timed out")?
            .map_err(|e| e.to_string())
    }
}
