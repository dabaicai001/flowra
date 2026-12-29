mod dispatch;
pub(crate) mod exchange;
mod server;
mod tls;
mod wire;
mod worker;

use crate::Role;
use crate::dispatch::{PLUGIN, Resources, Scheduler};
use crate::plugin::PluginStore;
use dispatch::Dispatch;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::runtime::{Builder, Runtime};
use tokio::time::{Instant, timeout_at};

pub(crate) const LEASE: Duration = Duration::from_secs(3);
const HANDSHAKE: Duration = Duration::from_secs(3);
type Result<T> = std::result::Result<T, &'static str>;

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
}

#[derive(Default)]
struct State {
    online: BTreeMap<String, Online>,
    last_error: Option<&'static str>,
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
}

impl Lease {
    fn register(
        state: Shared,
        id: String,
        instance: String,
        session: String,
        expires: Instant,
        resources: Option<Resources>,
        execution: Option<Value>,
    ) -> Option<Self> {
        {
            let mut status = state.lock().unwrap();
            let now = Instant::now();
            if expires <= now || status.online.get(&id).is_some_and(|old| old.expires > now) {
                return None;
            }
            status.online.insert(
                id.clone(),
                Online {
                    instance,
                    session: session.clone(),
                    seq: 0,
                    resources,
                    execution,
                    expires,
                },
            );
        }
        Some(Self { state, id, session })
    }

    fn renew(&self, seq: u64, expires: Instant) -> Result<()> {
        let mut status = self.state.lock().unwrap();
        let entry = status.online.get_mut(&self.id).ok_or("expired")?;
        let now = Instant::now();
        if entry.session != self.session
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
}

impl Drop for Lease {
    fn drop(&mut self) {
        let mut state = self.state.lock().unwrap();
        if state
            .online
            .get(&self.id)
            .is_some_and(|s| s.session == self.session)
        {
            state.online.remove(&self.id);
        }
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
                drop(state);
                event["workers"] = json!(online);
            }
            Role::Worker => {
                if let Some(transfer) = &self.transfer {
                    event["transfer"] = transfer.snapshot();
                }
                event["registered"] = json!(!state.online.is_empty());
                event["lease"] = json!(state.online.values().next());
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

    /// Ask a Worker session to reconnect and re-read the plugin catalog.
    pub fn request_reload(&self) -> bool {
        let Some(reload) = &self.reload else {
            return false;
        };
        reload.store(true, Ordering::Release);
        true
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
                let msg = wire::Message::Ack {
                    session: "test".into(),
                    seq: 1,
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
        let register = |session: &str| {
            Lease::register(
                state.clone(),
                "a".into(),
                "i".into(),
                session.into(),
                Instant::now() + LEASE,
                None,
                None,
            )
        };
        let old = register("old").unwrap();
        assert!(register("duplicate").is_none());
        state.lock().unwrap().online.get_mut("a").unwrap().expires = Instant::now();
        assert!(old.renew(1, Instant::now() + LEASE).is_err());
        let current = register("new").unwrap();
        assert!(old.renew(1, Instant::now() + LEASE).is_err());
        drop(old);
        current.renew(1, Instant::now() + LEASE).unwrap();
        assert!(current.renew(1, Instant::now() + LEASE).is_err());
        assert!(current.renew(3, Instant::now() + LEASE).is_err());
        assert_eq!(state.lock().unwrap().online["a"].seq, 1);
    }
}
