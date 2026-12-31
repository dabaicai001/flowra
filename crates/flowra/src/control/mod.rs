mod directory;
mod dispatch;
pub(crate) mod exchange;
mod server;
mod tls;
mod wire;
mod worker;

use crate::Role;
use crate::dispatch::{PLUGIN, Resources, Scheduler};
use crate::plugin::PluginStore;
use crate::plugin::runtime_registry::{RuntimeLimits, RuntimeSettings};
use directory::NodeDirectory;
pub(crate) use directory::{MAX_NODE_SAMPLES, NodeRecord};
use dispatch::Dispatch;
pub(crate) use dispatch::TerminalHook;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::runtime::{Builder, Runtime};
use tokio::sync::Notify;
use tokio::time::{Instant, timeout_at};

pub(crate) const LEASE: Duration = Duration::from_secs(3);
const HANDSHAKE: Duration = Duration::from_secs(3);
const SAMPLE_CAP: usize = 8192;
type Result<T> = std::result::Result<T, &'static str>;

pub(crate) fn wire_version() -> u16 {
    wire::VERSION
}

pub(crate) fn unix_ns() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_nanos().min(u64::MAX as u128) as u64)
        .unwrap_or(0)
}

fn unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

fn remember(samples: &Mutex<Vec<u64>>, value: u64) {
    if value > 60_000_000_000 {
        return;
    }
    if let Ok(mut values) = samples.lock() {
        if values.len() >= SAMPLE_CAP {
            values.remove(0);
        }
        values.push(value);
    }
}

fn percentile(sorted: &[u64], percent: usize) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let rank = (percent * sorted.len())
        .div_ceil(100)
        .clamp(1, sorted.len());
    sorted[rank - 1]
}

fn latency_stats(samples: &Mutex<Vec<u64>>) -> Value {
    let mut values = samples
        .lock()
        .map(|values| values.clone())
        .unwrap_or_default();
    values.sort_unstable();
    let max = values.last().copied().unwrap_or(0);
    json!({
        "samples": values.len(),
        "p50Ns": percentile(&values, 50),
        "p95Ns": percentile(&values, 95),
        "p99Ns": percentile(&values, 99),
        "maxNs": max,
    })
}

/// Bounded, lock-light protocol counters for T20-A latency and idle polling
/// evidence. Samples are local wall-clock nanoseconds; same-host benchmarks
/// share a clock and cross-host runs must calibrate it (T32).
#[derive(Default)]
pub(crate) struct ControlMetrics {
    heartbeats: AtomicU64,
    dispatch_sent: AtomicU64,
    results: AtomicU64,
    progress: AtomicU64,
    errors: AtomicU64,
    backpressure: AtomicU64,
    business_polls: AtomicU64,
    dispatch: Mutex<Vec<u64>>,
    report: Mutex<Vec<u64>>,
    transport: Mutex<Vec<u64>>,
    first_dispatch_ns: AtomicU64,
    last_dispatch_ns: AtomicU64,
}

impl ControlMetrics {
    pub(crate) fn heartbeat(&self) {
        self.heartbeats.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn result(&self) {
        self.results.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn progress(&self) {
        self.progress.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn error(&self) {
        self.errors.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn backpressure(&self) {
        self.backpressure.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn dispatch_sent(&self, sent_at_ns: u64) {
        self.dispatch_sent.fetch_add(1, Ordering::Relaxed);
        let _ = self.first_dispatch_ns.compare_exchange(
            0,
            sent_at_ns,
            Ordering::Relaxed,
            Ordering::Relaxed,
        );
        self.last_dispatch_ns.store(sent_at_ns, Ordering::Relaxed);
    }

    pub(crate) fn record_latency(
        &self,
        sent_at: u64,
        received_at: u64,
        applied_at: u64,
        observed_at: u64,
    ) {
        if sent_at == 0 {
            return;
        }
        if received_at >= sent_at {
            remember(&self.transport, received_at - sent_at);
        }
        if applied_at >= sent_at {
            remember(&self.dispatch, applied_at - sent_at);
        }
        if applied_at > 0 && observed_at >= applied_at {
            remember(&self.report, observed_at - applied_at);
        }
    }

    pub(crate) fn snapshot(&self) -> Value {
        json!({
            "businessPolls": self.business_polls.load(Ordering::Relaxed),
            "heartbeats": self.heartbeats.load(Ordering::Relaxed),
            "dispatchSent": self.dispatch_sent.load(Ordering::Relaxed),
            "results": self.results.load(Ordering::Relaxed),
            "progress": self.progress.load(Ordering::Relaxed),
            "errors": self.errors.load(Ordering::Relaxed),
            "backpressure": self.backpressure.load(Ordering::Relaxed),
            "dispatch": latency_stats(&self.dispatch),
            "report": latency_stats(&self.report),
            "transport": latency_stats(&self.transport),
            "firstDispatchAtNs": self.first_dispatch_ns.load(Ordering::Relaxed),
            "lastDispatchAtNs": self.last_dispatch_ns.load(Ordering::Relaxed),
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Endpoint {
    address: SocketAddr,
    server_name: String,
    server_id: String,
}

fn validate_endpoints(endpoints: &[Endpoint], mode: flowra_security::Mode) -> Result<()> {
    if !(1..=5).contains(&endpoints.len()) {
        return Err("expected one to five coordinator endpoints");
    }
    for (index, peer) in endpoints.iter().enumerate() {
        flowra_security::validate_connect(peer.address, mode)
            .map_err(|_| "invalid coordinator address")?;
        crate::transport::server_name(&peer.server_name)
            .map_err(|_| "invalid control.server_name")?;
        if !crate::config::valid_id(&peer.server_id)
            || peer.address.port() == 0
            || endpoints[..index]
                .iter()
                .any(|p| p.server_id == peer.server_id || p.address == peer.address)
        {
            return Err("invalid or duplicate coordinator identity/address");
        }
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Settings {
    address: SocketAddr,
    #[serde(default, deserialize_with = "crate::config::explicit_value")]
    advertise_address: Option<SocketAddr>,
    ca: PathBuf,
    certificate: PathBuf,
    key: PathBuf,
    #[serde(default, deserialize_with = "crate::config::explicit_value")]
    revocations: Option<PathBuf>,
    #[serde(default, deserialize_with = "crate::config::explicit_value")]
    server_name: Option<String>,
    #[serde(default, deserialize_with = "crate::config::explicit_value")]
    server_id: Option<String>,
    #[serde(default)]
    alternates: Vec<Endpoint>,
    #[serde(default)]
    workers: BTreeMap<String, PathBuf>,
    #[serde(default, deserialize_with = "crate::config::explicit_value")]
    job_store: Option<PathBuf>,
    #[serde(default, deserialize_with = "crate::config::explicit_value")]
    resources: Option<Resources>,
    #[serde(default, deserialize_with = "crate::config::explicit_value")]
    exchange: Option<exchange::Config>,
    #[serde(default, deserialize_with = "crate::config::explicit_value")]
    plugins: Option<PathBuf>,
    #[serde(default, deserialize_with = "crate::config::explicit_value")]
    plugin_versions: Option<Vec<String>>,
    /// Explicit opt-in to strict plugin admission in development. Production
    /// deployment mode always enforces these checks, even if omitted or false.
    #[serde(default)]
    production: bool,
    #[serde(default, deserialize_with = "crate::config::explicit_value")]
    native_policy: Option<PathBuf>,
    #[serde(default, deserialize_with = "crate::config::explicit_value")]
    transfer: Option<PathBuf>,
    /// Worker-side host CPU/memory/disk/network sampling for the T04 Worker
    /// detail page. Defaults to on; `false` is an explicit, visible absence
    /// (the page shows "暂无数据"), never an invented zero.
    #[serde(default = "default_host_metrics")]
    host_metrics: bool,
    /// T12 bounded runtime cache/release settings (Worker only).
    #[serde(default)]
    runtime: Option<RuntimeSettings>,
}

fn default_host_metrics() -> bool {
    true
}

impl Settings {
    fn validate_coordinator(&self, mode: flowra_security::Mode) -> Result<()> {
        flowra_security::validate_listen(self.address, mode, self.advertise_address)
            .map_err(|_| "invalid control.address")?;
        if mode.is_production() && self.revocations.is_none() {
            return Err("production control requires revocation state");
        }
        if !self.alternates.is_empty() {
            return Err("control.alternates is worker-only");
        }
        if self.server_name.is_some() || self.server_id.is_some() {
            return Err("server_name/server_id are worker-only");
        }
        if self.transfer.is_some() {
            return Err("transfer is worker-only");
        }
        if self.resources.is_some() || self.exchange.is_some() {
            return Err("resources are worker-only");
        }
        if self.runtime.is_some() {
            return Err("runtime is worker-only");
        }
        Ok(())
    }

    pub(crate) fn preflight(
        &self,
        base: &Path,
        node: &str,
        mode: flowra_security::Mode,
    ) -> Result<()> {
        self.validate_coordinator(mode)?;
        let credentials = tls::Credentials::load(base, self)?;
        let chain = crate::transport::load_certificates(&base.join(&self.certificate))?;
        credentials.verify_peer(
            chain.first().ok_or("missing_certificate")?.as_ref(),
            node,
            flowra_security::pki::NodeRole::Coordinator,
        )?;
        credentials.server_assets(base, &self.workers)?.acceptor()?;
        Ok(())
    }

    fn strict_plugins(&self, mode: flowra_security::Mode) -> bool {
        mode.is_production() || self.production
    }
}

#[derive(Clone, Serialize)]
struct Online {
    instance: String,
    session: String,
    seq: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    resources: Option<Resources>,
    #[serde(skip_serializing_if = "Option::is_none")]
    execution: Option<Value>,
    #[serde(skip)]
    expires: Instant,
    /// Connection token of the currently owning TLS stream. A resumed session
    /// keeps its session id but replaces this token so frames from the old
    /// stream can never renew or mutate the new connection's state.
    #[serde(skip)]
    conn: String,
    #[serde(skip)]
    wake: Arc<Notify>,
    #[serde(skip)]
    stop: Arc<Notify>,
    #[serde(skip)]
    pending: Option<wire::Instruction>,
    #[serde(skip)]
    server_seq: u64,
    #[serde(skip)]
    result_seq: u64,
    #[serde(skip)]
    acked_instruction: Option<String>,
}

struct State {
    online: BTreeMap<String, Online>,
    directory: NodeDirectory,
    /// Stable node IDs whose maintenance state is `draining`. Loaded from the
    /// management store at startup and updated only by audited operations.
    draining: BTreeSet<String>,
    last_error: Option<&'static str>,
    metrics: Arc<ControlMetrics>,
}

impl Default for State {
    fn default() -> Self {
        Self {
            online: BTreeMap::new(),
            directory: NodeDirectory::default(),
            draining: BTreeSet::new(),
            last_error: None,
            metrics: Arc::new(ControlMetrics::default()),
        }
    }
}

type Shared = Arc<Mutex<State>>;

pub(crate) fn identifier() -> Result<String> {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).map_err(|_| "randomness_unavailable")?;
    Ok(format!("{:032x}", u128::from_be_bytes(bytes)))
}

async fn before<T>(deadline: Instant, op: impl Future<Output = Result<T>>) -> Result<T> {
    let result = timeout_at(deadline, op).await.map_err(|_| "timeout")??;
    if Instant::now() >= deadline {
        return Err("timeout");
    }
    Ok(result)
}

// The connection owns its registration. Dropping an expired stream cannot
// remove a replacement session with the same stable node ID.
struct Lease {
    state: Shared,
    id: String,
    session: String,
    conn: String,
}

impl Lease {
    #[allow(clippy::too_many_arguments)]
    fn register(
        state: Shared,
        id: String,
        instance: String,
        session: String,
        conn: String,
        expires: Instant,
        resources: Option<Resources>,
        execution: Option<Value>,
    ) -> Option<Self> {
        let resources_value = resources
            .as_ref()
            .and_then(|value| serde_json::to_value(value).ok());
        let mut old_stop = None;
        {
            let mut status = state.lock().unwrap();
            let now = Instant::now();
            if expires <= now {
                return None;
            }
            if let Some(old) = status.online.get(&id) {
                if old.expires > now {
                    return None;
                }
                old_stop = Some(old.stop.clone());
            }
            status.directory.register(
                &id,
                &instance,
                &session,
                &conn,
                resources_value,
                execution.as_ref(),
                0,
                0,
                LEASE.as_millis() as u64,
                unix_ms(),
            );
            status.online.insert(
                id.clone(),
                Online {
                    instance,
                    session: session.clone(),
                    seq: 0,
                    resources,
                    execution,
                    expires,
                    conn: conn.clone(),
                    wake: Arc::new(Notify::new()),
                    stop: Arc::new(Notify::new()),
                    pending: None,
                    server_seq: 0,
                    result_seq: 0,
                    acked_instruction: None,
                },
            );
        }
        if let Some(stop) = old_stop {
            stop.notify_one();
        }
        Some(Self {
            state,
            id,
            session,
            conn,
        })
    }

    /// Take over a live session from a previous connection of the same Worker
    /// process. The caller already proved possession of the node certificate
    /// and the opaque session id; instance identity must also match.
    fn resume(
        state: Shared,
        id: String,
        instance: String,
        session: String,
        conn: String,
        expires: Instant,
        resources: Option<Resources>,
    ) -> Option<(Self, Option<wire::Instruction>, u64)> {
        let resources_value = resources
            .as_ref()
            .and_then(|value| serde_json::to_value(value).ok());
        let old_stop;
        let (pending, server_seq, original_session) = {
            let mut status = state.lock().unwrap();
            let now = Instant::now();
            let entry = status.online.get_mut(&id)?;
            if entry.session != session || entry.instance != instance || entry.expires <= now {
                return None;
            }
            old_stop = Some(entry.stop.clone());
            entry.conn = conn.clone();
            entry.expires = expires;
            if resources.is_some() {
                entry.resources = resources;
            }
            entry.wake = Arc::new(Notify::new());
            entry.stop = Arc::new(Notify::new());
            let pending = entry.pending.clone();
            let server_seq = entry.server_seq;
            let original_session = entry.session.clone();
            status.directory.resume(
                &id,
                &instance,
                &session,
                &conn,
                resources_value,
                None,
                LEASE.as_millis() as u64,
                unix_ms(),
            );
            (pending, server_seq, original_session)
        };
        if let Some(stop) = old_stop {
            stop.notify_one();
        }
        Some((
            Self {
                state,
                id,
                session: original_session,
                conn,
            },
            pending,
            server_seq,
        ))
    }

    fn renew(&self, seq: u64, expires: Instant) -> Result<()> {
        let mut status = self.state.lock().unwrap();
        let entry = status.online.get_mut(&self.id).ok_or("expired")?;
        let now = Instant::now();
        if entry.session != self.session
            || entry.conn != self.conn
            || now >= entry.expires
            || now >= expires
            || entry.seq.checked_add(1) != Some(seq)
        {
            return Err("invalid_heartbeat");
        }
        entry.seq = seq;
        entry.expires = expires;
        Ok(())
    }

    fn touch(&self, expires: Instant) -> Result<()> {
        let mut status = self.state.lock().unwrap();
        let entry = status.online.get_mut(&self.id).ok_or("expired")?;
        let now = Instant::now();
        if entry.session != self.session
            || entry.conn != self.conn
            || now >= entry.expires
            || now >= expires
        {
            return Err("expired");
        }
        entry.expires = expires;
        Ok(())
    }

    fn with_online<R>(&self, f: impl FnOnce(&mut Online) -> R) -> Option<R> {
        let mut status = self.state.lock().unwrap();
        let now = Instant::now();
        let entry = status.online.get_mut(&self.id)?;
        if entry.session != self.session || entry.conn != self.conn || now >= entry.expires {
            return None;
        }
        Some(f(entry))
    }

    fn current(&self) -> bool {
        self.with_online(|_| ()).is_some()
    }

    fn observe_protocol(&self, min: u16, max: u16) {
        let mut status = self.state.lock().unwrap();
        status.directory.observe_protocol(&self.id, min, max);
    }

    /// Mirror a validated heartbeat into the bounded node directory after the
    /// lease itself has been renewed. A stale/expired lease is ignored.
    fn record_heartbeat(&self, seq: u64, execution: Option<&Value>) {
        let mut status = self.state.lock().unwrap();
        let now = Instant::now();
        let live = status.online.get(&self.id).is_some_and(|entry| {
            entry.session == self.session && entry.conn == self.conn && entry.expires > now
        });
        if !live {
            return;
        }
        status.directory.heartbeat(
            &self.id,
            &self.session,
            &self.conn,
            seq,
            execution,
            LEASE.as_millis() as u64,
            unix_ms(),
        );
    }

    /// Mirror an accepted Result frame (lease touch + latest execution).
    fn record_activity(&self, execution: Option<&Value>) {
        let mut status = self.state.lock().unwrap();
        let now = Instant::now();
        let live = status.online.get(&self.id).is_some_and(|entry| {
            entry.session == self.session && entry.conn == self.conn && entry.expires > now
        });
        if !live {
            return;
        }
        status.directory.activity(
            &self.id,
            &self.session,
            &self.conn,
            execution,
            LEASE.as_millis() as u64,
            unix_ms(),
        );
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        let mut state = self.state.lock().unwrap();
        if state
            .online
            .get(&self.id)
            .is_some_and(|s| s.session == self.session && s.conn == self.conn)
        {
            state.online.remove(&self.id);
        }
        state
            .directory
            .disconnect(&self.id, &self.session, &self.conn, unix_ms());
    }
}

/// Read-only projection of one Worker for the node detail/list APIs.
pub(crate) struct NodeView {
    pub record: NodeRecord,
    pub online: bool,
    pub lease_remaining_ms: Option<u64>,
    pub online_for_ms: Option<u64>,
}

fn node_view_of(
    record: &NodeRecord,
    online: &BTreeMap<String, Online>,
    now: Instant,
    now_ms: u64,
) -> NodeView {
    let entry = online.get(&record.id).filter(|entry| {
        entry.session == record.session && entry.conn == record.conn && entry.expires > now
    });
    let live = record.online && entry.is_some();
    NodeView {
        record: record.clone(),
        online: live,
        lease_remaining_ms: entry.map(|entry| {
            entry
                .expires
                .saturating_duration_since(now)
                .as_millis()
                .min(u128::from(u64::MAX)) as u64
        }),
        online_for_ms: live.then(|| now_ms.saturating_sub(record.online_since_at_ms)),
    }
}

pub(crate) struct Control {
    _runtime: Runtime,
    state: Shared,
    pub address: SocketAddr,
    pub dispatch: Option<Dispatch>,
    pub plugins: Option<Arc<Mutex<PluginStore>>>,
    reload: Option<Arc<AtomicBool>>,
    transfer: Option<Arc<flowra_store::transfer::Metrics>>,
}

impl Control {
    pub fn start(
        role: Role,
        node: &str,
        mut settings: Settings,
        base: &Path,
        limit: Option<usize>,
        mode: flowra_security::Mode,
        shared: Option<Arc<crate::storage::SharedBackend>>,
    ) -> Result<Self> {
        let mut address = settings.address;
        let runtime_limits: Option<RuntimeLimits> = match role {
            Role::Coordinator => None,
            Role::Worker => {
                if settings.runtime.is_some() && settings.plugins.is_none() {
                    return Err("runtime requires a Worker plugin store");
                }
                settings
                    .runtime
                    .as_ref()
                    .map(RuntimeSettings::limits)
                    .transpose()?
            }
        };
        match role {
            Role::Coordinator => settings.validate_coordinator(mode)?,
            Role::Worker => {
                flowra_security::validate_connect(settings.address, mode)
                    .map_err(|_| "invalid control.address")?;
                if settings.advertise_address.is_some() {
                    return Err("advertise_address is coordinator-only");
                }
                if mode.is_production() && settings.revocations.is_none() {
                    return Err("production control requires revocation state");
                }
                if mode.is_production() && settings.server_name.is_none() {
                    return Err("production worker requires control.server_name");
                }
                if mode.is_production() && settings.server_id.is_none() {
                    return Err("production worker requires control.server_id");
                }
            }
        }
        let credentials = tls::Credentials::load(base, &settings)?;
        let runtime = Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map_err(|_| "cannot start control runtime")?;
        let state = Shared::default();
        let mut dispatch = None;
        let mut transfer = None;
        let reload = (role == Role::Worker).then(|| Arc::new(AtomicBool::new(false)));
        if settings.plugin_versions.is_some()
            && (settings.plugins.is_none() || role != Role::Worker)
        {
            return Err("plugin_versions requires a Worker plugin store");
        }
        let plugins = match &settings.plugins {
            Some(path) if path.as_os_str().is_empty() || path == Path::new(":memory:") => {
                return Err("plugins requires a directory");
            }
            Some(path) => {
                let mut store = match &shared {
                    Some(shared) => {
                        PluginStore::open_shared(shared.clone(), &base.join("plugin-cache"))?
                    }
                    None => PluginStore::open(&base.join(path))?,
                };
                if let Some(limits) = runtime_limits.clone() {
                    store.set_runtime_limits(limits);
                }
                if let Some(pins) = &settings.plugin_versions {
                    store.select_versions(pins)?;
                }
                if let Some(policy) = &settings.native_policy {
                    if role != Role::Worker || policy.as_os_str().is_empty() {
                        return Err("native_policy requires a Worker policy file");
                    }
                    store.set_native_policy(base.join(policy));
                }
                if settings.strict_plugins(mode) {
                    store.set_production(true);
                }
                Some(Arc::new(Mutex::new(store)))
            }
            None => None,
        };
        match role {
            Role::Coordinator => {
                let assets = credentials.server_assets(base, &settings.workers)?;
                let listener = runtime
                    .block_on(tokio::net::TcpListener::bind(address))
                    .map_err(|_| "control bind failed")?;
                address = listener
                    .local_addr()
                    .map_err(|_| "missing listener address")?;
                if let Some(path) = settings.job_store.clone()
                    && (path.as_os_str().is_empty() || path == Path::new(":memory:"))
                {
                    return Err("job_store requires a file");
                }
                if settings.job_store.is_some() || shared.is_some() {
                    let scheduler = match shared.clone() {
                        Some(shared) => {
                            Scheduler::open_shared(shared, limit.ok_or("missing job limit")?)?
                        }
                        None => Scheduler::open(
                            &base.join(settings.job_store.as_ref().ok_or("missing job store")?),
                            limit.ok_or("missing job limit")?,
                        )?,
                    };
                    let engine = Dispatch::new(state.clone(), scheduler, plugins.clone());
                    runtime.spawn(engine.clone().maintain());
                    dispatch = Some(engine);
                }
                runtime.spawn(server::serve(
                    listener,
                    assets,
                    state.clone(),
                    dispatch.clone(),
                    shared
                        .as_ref()
                        .and_then(|s| s.leadership.as_ref())
                        .map(|l| l.deadline.clone()),
                ));
            }
            Role::Worker => {
                if let Some(path) = &settings.transfer {
                    let store = plugins.as_ref().ok_or("transfer requires plugins")?;
                    if settings.native_policy.is_none() || shared.is_none() {
                        return Err("transfer requires native policy and shared storage");
                    }
                    let path = base
                        .join(path)
                        .canonicalize()
                        .map_err(|_| "invalid transfer configuration path")?;
                    let config = flowra_store::transfer::Config::load(&path, mode)?;
                    if node == config.node() {
                        return Err("use a separate transfer identity");
                    }
                    let listener = runtime
                        .block_on(tokio::net::TcpListener::bind(config.address()))
                        .map_err(|_| "transfer bind failed")?;
                    let metrics = Arc::new(flowra_store::transfer::Metrics::default());
                    runtime.spawn(flowra_store::transfer::serve(
                        config,
                        listener,
                        metrics.clone(),
                    ));
                    transfer = Some(metrics);
                    store
                        .lock()
                        .map_err(|_| "plugin store unavailable")?
                        .set_transfer(path, mode);
                }
                if settings
                    .resources
                    .as_ref()
                    .is_some_and(|r| !r.plugins.is_empty())
                {
                    return Err("plugins is derived from the plugin store");
                }
                if settings
                    .resources
                    .as_ref()
                    .is_some_and(|r| !r.exchange_peers.is_empty())
                {
                    return Err("exchangePeers is derived from exchange.peers");
                }
                let exchange = if let Some(config) = settings.exchange {
                    let resources = settings
                        .resources
                        .as_mut()
                        .ok_or("exchange requires resources")?;
                    let network = exchange::Network::new(config, node, base, &credentials, mode)?;
                    resources.exchange_peers = network.peers();
                    Some(Arc::new(network))
                } else {
                    None
                };
                if let Some(store) = &plugins {
                    let resources = settings
                        .resources
                        .as_mut()
                        .ok_or("plugins require resources")?;
                    if !resources.capabilities.iter().any(|c| c == PLUGIN) {
                        return Err("plugins require plugin capability");
                    }
                    let artifacts = store
                        .lock()
                        .map_err(|_| "plugin store unavailable")?
                        .advertised_artifacts()
                        .map_err(|_| "plugin store unavailable")?;
                    if artifacts.len() > crate::dispatch::MAX_WORKER_PLUGINS {
                        return Err("worker_plugin_limit_exceeded");
                    }
                    resources.plugins = artifacts.into();
                }
                if settings.job_store.is_some()
                    || settings.resources.as_ref().is_some_and(|r| !r.valid())
                {
                    return Err("invalid worker resources or job_store");
                }
                if address.port() == 0 || !settings.workers.is_empty() {
                    return Err("worker needs a nonzero port and no worker allowlist");
                }
                let server_name = settings
                    .server_name
                    .clone()
                    .unwrap_or_else(|| "localhost".to_owned());
                let server_id = settings
                    .server_id
                    .clone()
                    .unwrap_or_else(|| "coordinator".to_owned());
                let mut endpoints = vec![Endpoint {
                    address,
                    server_name,
                    server_id,
                }];
                endpoints.extend(settings.alternates);
                validate_endpoints(&endpoints, mode)?;
                runtime.spawn(worker::connect(worker::WorkerConnection {
                    endpoints,
                    tls: credentials,
                    id: node.to_owned(),
                    instance: identifier()?,
                    state: state.clone(),
                    resources: settings.resources,
                    plugins: plugins.clone(),
                    exchange,
                    transfer: transfer.clone(),
                    reload: reload.clone().ok_or("missing worker reload flag")?,
                    host_metrics: settings.host_metrics,
                }));
            }
        }
        Ok(Self {
            _runtime: runtime,
            state,
            address,
            dispatch,
            plugins,
            reload,
            transfer,
        })
    }

    pub fn health(&self, role: Role, event: &mut Value) {
        let mut state = self.state.lock().unwrap();
        let now = Instant::now();
        state.online.retain(|_, s| s.expires > now);
        event["last_control_error"] = json!(state.last_error);
        match role {
            Role::Coordinator => {
                let online = state.online.clone();
                let metrics = state.metrics.snapshot();
                drop(state);
                event["workers"] = json!(online);
                event["control"] = metrics;
            }
            Role::Worker => {
                if let Some(transfer) = &self.transfer {
                    event["transfer"] = transfer.snapshot();
                }
                event["registered"] = json!(!state.online.is_empty());
                event["lease"] = json!(state.online.values().next());
                event["control"] = state.metrics.snapshot();
            }
        }
    }

    pub fn has_workers(&self) -> bool {
        let now = Instant::now();
        self.state
            .lock()
            .unwrap()
            .online
            .values()
            .any(|s| s.expires > now)
    }

    /// Bounded directory view for the cluster/Worker detail APIs. Sorted by
    /// stable node id. Includes Workers that have gone offline recently.
    pub(crate) fn node_views(&self, now_ms: u64) -> Vec<NodeView> {
        let state = self.state.lock().unwrap();
        let now = Instant::now();
        state
            .directory
            .records()
            .values()
            .map(|record| node_view_of(record, &state.online, now, now_ms))
            .collect()
    }

    pub(crate) fn node_view(&self, id: &str, now_ms: u64) -> Option<NodeView> {
        let state = self.state.lock().unwrap();
        let now = Instant::now();
        state
            .directory
            .get(id)
            .map(|record| node_view_of(record, &state.online, now, now_ms))
    }

    /// Ask a Worker session to reconnect and re-read the plugin catalog.
    pub fn request_reload(&self) -> bool {
        let Some(reload) = &self.reload else {
            return false;
        };
        reload.store(true, Ordering::Release);
        true
    }

    /// Replace the in-memory drain set from the durable maintenance records.
    pub(crate) fn load_draining(&self, ids: impl IntoIterator<Item = String>) {
        let mut state = self.state.lock().unwrap();
        state.draining = ids.into_iter().collect();
    }

    /// Mark one node as draining or active. The scheduler reads this flag
    /// through `Dispatch::run`; it never changes leases or running bindings.
    pub(crate) fn set_draining(&self, id: &str, draining: bool) -> bool {
        let mut state = self.state.lock().unwrap();
        if draining {
            state.draining.insert(id.to_owned())
        } else {
            state.draining.remove(id)
        }
    }

    pub(crate) fn draining_ids(&self) -> Vec<String> {
        self.state
            .lock()
            .unwrap()
            .draining
            .iter()
            .cloned()
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn alternate_coordinators_require_independent_identities_and_addresses() {
        use flowra_security::Mode;
        let peer = |i: u16| Endpoint {
            address: format!("192.0.2.{i}:9000").parse().unwrap(),
            server_name: format!("c{i}.internal"),
            server_id: format!("c{i}"),
        };
        let mut peers = vec![peer(1), peer(2), peer(3)];
        assert!(validate_endpoints(&peers, Mode::Production).is_ok());
        peers[2].server_id = "c1".into();
        assert!(validate_endpoints(&peers, Mode::Production).is_err());
        peers[2] = peer(3);
        peers[2].address = peers[1].address;
        assert!(validate_endpoints(&peers, Mode::Production).is_err());
        peers[2].address = "127.0.0.1:9000".parse().unwrap();
        assert!(validate_endpoints(&peers, Mode::Production).is_err());
        assert!(
            validate_endpoints(&(1..=6).map(peer).collect::<Vec<_>>(), Mode::Production).is_err()
        );
    }

    #[test]
    fn production_mode_cannot_disable_plugin_isolation() {
        use flowra_security::Mode;
        let mut raw = json!({
            "address":"192.0.2.1:9000", "ca":"ca.pem",
            "certificate":"worker.der", "key":"worker.key"
        });
        for value in [None, Some(false), Some(true)] {
            if let Some(setting) = value {
                raw["production"] = json!(setting);
            }
            let settings: Settings = serde_json::from_value(raw.clone()).unwrap();
            assert!(settings.strict_plugins(Mode::Production));
            assert_eq!(
                settings.strict_plugins(Mode::Development),
                value == Some(true)
            );
        }
    }

    #[test]
    fn stalled_reader_cannot_block_a_write_past_its_deadline() {
        Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
            .block_on(async {
                let (mut writer, _stalled) = tokio::io::duplex(1);
                let msg = wire::Message::HeartbeatAck {
                    session: "test".into(),
                    conn: "conn".into(),
                    seq: 1,
                    server_seq: 0,
                };
                assert_eq!(
                    before(
                        Instant::now() + Duration::from_millis(30),
                        wire::write(&mut writer, &msg)
                    )
                    .await,
                    Err("timeout")
                );
            });
    }

    #[test]
    fn worker_registration_includes_free_slots_before_first_poll() {
        let state = Shared::default();
        let resources = Resources {
            slots: 2,
            capabilities: vec![PLUGIN.into()],
            exchange_peers: vec![],
            plugins: Default::default(),
            pool: "default".into(),
            labels: BTreeMap::new(),
            cpu_millis: 2000,
            memory_mib: 2048,
        };
        let executor = crate::dispatch::Executor::new(resources.clone(), None, None);
        let _lease = Lease::register(
            state.clone(),
            "worker".into(),
            "instance".into(),
            "session".into(),
            "conn".into(),
            Instant::now() + LEASE,
            Some(resources),
            Some(executor.health()),
        )
        .unwrap();
        let worker = json!(state.lock().unwrap().online["worker"]);
        assert_eq!(worker["seq"], 0);
        assert_eq!(worker["execution"]["free"]["slots"], 2);
    }

    #[test]
    fn old_session_cannot_renew_or_remove_replacement() {
        let state = Shared::default();
        let register = |session: &str, conn: &str| {
            Lease::register(
                state.clone(),
                "a".into(),
                "i".into(),
                session.into(),
                conn.into(),
                Instant::now() + LEASE,
                None,
                None,
            )
        };
        let old = register("old", "old-conn").unwrap();
        assert!(register("duplicate", "other-conn").is_none());
        state.lock().unwrap().online.get_mut("a").unwrap().expires = Instant::now();
        assert!(old.renew(1, Instant::now() + LEASE).is_err());
        let current = register("new", "new-conn").unwrap();
        assert!(old.renew(1, Instant::now() + LEASE).is_err());
        drop(old);
        current.renew(1, Instant::now() + LEASE).unwrap();
        assert!(current.renew(1, Instant::now() + LEASE).is_err());
        assert!(current.renew(3, Instant::now() + LEASE).is_err());
        assert_eq!(state.lock().unwrap().online["a"].seq, 1);
    }

    #[test]
    fn resume_keeps_session_but_isolates_the_old_connection() {
        let state = Shared::default();
        let conn = |name: &str| {
            Lease::register(
                state.clone(),
                "a".into(),
                "i".into(),
                "session".into(),
                name.into(),
                Instant::now() + LEASE,
                None,
                None,
            )
        };
        let old = conn("first").unwrap();
        drop(old);
        // A fresh registration after drop gets a brand new session.
        let first = conn("first").unwrap();
        let first_stop = state.lock().unwrap().online.get("a").unwrap().stop.clone();
        first.with_online(|online| {
            online.server_seq = 4;
            online.pending = Some(wire::Instruction {
                instruction_id: "s-4".into(),
                seq: 4,
                orders: vec![],
                urgent: false,
                sent_at_ns: 0,
            });
        });
        let (resumed, pending, seq) = Lease::resume(
            state.clone(),
            "a".into(),
            "i".into(),
            "session".into(),
            "second".into(),
            Instant::now() + LEASE,
            None,
        )
        .unwrap();
        assert_eq!(seq, 4);
        assert_eq!(pending.unwrap().instruction_id, "s-4");
        assert!(!first.current());
        assert!(resumed.current());
        // The superseded connection cannot renew or remove the replacement.
        let _ = first_stop;
        drop(first);
        assert!(state.lock().unwrap().online.contains_key("a"));
        // Resuming a mismatched instance or expired lease must fail.
        assert!(
            Lease::resume(
                state.clone(),
                "a".into(),
                "other-instance".into(),
                "session".into(),
                "third".into(),
                Instant::now() + LEASE,
                None,
            )
            .is_none()
        );
        drop(resumed);
        assert!(!state.lock().unwrap().online.contains_key("a"));
    }
}
