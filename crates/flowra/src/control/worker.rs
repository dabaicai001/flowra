use super::exchange::Network;
use super::tls::Credentials;
use super::wire::{
    self, INBOUND_CAPACITY, Instruction, Message, OUTBOUND_CAPACITY, Rejection, Resume, VERSION,
};
use super::{HANDSHAKE, LEASE, Lease, Result, Shared, before, unix_ns};
use crate::dispatch::{Allocation, Executor, Receipt, Resources};
use crate::host::HostSampler;
use crate::plugin::PluginStore;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::time::{Instant, sleep, timeout};

const RESULT_CACHE: usize = 64;

pub(super) struct WorkerConnection {
    pub endpoints: Vec<super::Endpoint>,
    pub tls: Credentials,
    pub id: String,
    pub instance: String,
    pub state: Shared,
    pub resources: Option<Resources>,
    pub plugins: Option<Arc<Mutex<PluginStore>>>,
    pub exchange: Option<Arc<Network>>,
    pub transfer: Option<Arc<flowra_store::transfer::Metrics>>,
    pub reload: Arc<AtomicBool>,
    pub host_metrics: bool,
}

/// State that survives a transport reconnect of the same Worker process. The
/// session id is reused only when the Coordinator proves it still holds the
/// matching lease (resume); otherwise everything is reset under a new session.
struct WorkerState {
    executor: Option<Executor>,
    host: Option<HostSampler>,
    agent: Value,
    session: Option<String>,
    heartbeat_seq: u64,
    result_seq: u64,
    last_server_seq: u64,
    results: BTreeMap<String, Vec<Receipt>>,
    order: VecDeque<String>,
}

impl WorkerState {
    fn execution(&mut self) -> Option<Value> {
        let mut value = self.executor.as_ref().map(Executor::health)?;
        value["agent"] = self.agent.clone();
        if let Some(host) = self.host.as_mut()
            && let Some(sample) = host.sample()
        {
            value["host"] = sample;
        }
        Some(value)
    }

    fn reset(
        &mut self,
        resources: Option<&Resources>,
        exchange: &Option<Arc<Network>>,
        plugins: &Option<Arc<Mutex<PluginStore>>>,
        reason: &str,
    ) {
        // Abort every old allocation first; dropping the executor cancels
        // native sessions and WASM invocations. Then drop all runtime cache
        // entries so a reload/reconnect never inherits resident plugin code.
        self.executor = None;
        if let Some(store) = plugins
            && let Ok(store) = store.lock()
        {
            store.runtime_registry().reset(reason);
        }
        self.executor = resources
            .map(|resources| Executor::new(resources.clone(), exchange.clone(), plugins.clone()));
        self.session = None;
        self.heartbeat_seq = 0;
        self.result_seq = 0;
        self.last_server_seq = 0;
        self.results.clear();
        self.order.clear();
    }

    fn cache_result(&mut self, instruction_id: String, receipts: Vec<Receipt>) {
        if self
            .results
            .insert(instruction_id.clone(), receipts)
            .is_none()
        {
            self.order.push_back(instruction_id);
        }
        while self.order.len() > RESULT_CACHE {
            if let Some(old) = self.order.pop_front() {
                self.results.remove(&old);
            }
        }
    }

    fn ack_result(&mut self, instruction_id: &str) {
        if self.results.remove(instruction_id).is_some() {
            self.order.retain(|id| id != instruction_id);
        }
    }
}

pub(super) async fn connect(setup: WorkerConnection) {
    let WorkerConnection {
        endpoints,
        tls,
        id,
        instance,
        state,
        mut resources,
        plugins,
        exchange,
        transfer,
        reload,
        host_metrics,
    } = setup;
    let host = host_metrics.then(HostSampler::new).flatten();
    let mut agent = json!({
        "name": "flowra",
        "version": env!("CARGO_PKG_VERSION"),
        "protocol": VERSION,
        "role": "worker",
        "hostMetrics": host_metrics,
    });
    if let Some(info) = crate::host::system_info().as_object() {
        for (key, value) in info {
            agent[key] = value.clone();
        }
    }
    let mut worker = WorkerState {
        executor: resources
            .as_ref()
            .map(|resources| Executor::new(resources.clone(), exchange.clone(), plugins.clone())),
        host,
        agent,
        session: None,
        heartbeat_seq: 0,
        result_seq: 0,
        last_server_seq: 0,
        results: BTreeMap::new(),
        order: VecDeque::new(),
    };
    let mut backoff = 100_u64;
    // The initial snapshot was already checked during startup.
    for (attempt, endpoint) in endpoints.iter().cycle().enumerate() {
        if attempt != 0
            && let (Some(store), Some(resources)) = (&plugins, &mut resources)
        {
            let scan = store
                .lock()
                .ok()
                .and_then(|store| store.advertised_artifacts().ok());
            let Some(artifacts) = scan else {
                state.lock().unwrap().last_error = Some("plugin_store_unavailable");
                sleep(Duration::from_secs(3)).await;
                continue;
            };
            if artifacts.len() > crate::dispatch::MAX_WORKER_PLUGINS {
                state.lock().unwrap().last_error = Some("worker_plugin_limit_exceeded");
                eprintln!(
                    "{}",
                    serde_json::json!({"event":"worker_plugin_limit_exceeded",
                    "count":artifacts.len(),"limit":crate::dispatch::MAX_WORKER_PLUGINS})
                );
                sleep(Duration::from_secs(10)).await;
                continue;
            }
            resources.plugins = artifacts.into();
            let changed = worker
                .executor
                .as_ref()
                .is_some_and(|executor| executor.resources().plugins != resources.plugins);
            if changed {
                worker.reset(
                    Some(resources),
                    &exchange,
                    &plugins,
                    "plugin_catalog_changed",
                );
            }
        }
        let result = session(
            SessionContext {
                address: endpoint.address,
                tls: &tls,
                server_name: &endpoint.server_name,
                server_id: &endpoint.server_id,
                id: &id,
                instance: &instance,
                control: &state,
                backoff: &mut backoff,
                reload: &reload,
                transfer: transfer.as_deref(),
                exchange: &exchange,
                plugins: &plugins,
            },
            &mut worker,
            resources.as_ref(),
        )
        .await;
        let reason = result.err();
        if reason == Some("reload_requested") {
            worker.reset(resources.as_ref(), &exchange, &plugins, "reload_requested");
        }
        state.lock().unwrap().last_error = reason;
        let jitter = getrandom::u64().unwrap_or_default() % (backoff / 2);
        sleep(Duration::from_millis(backoff + jitter)).await;
        backoff = (backoff * 2).min(if endpoints.len() > 1 { 400 } else { 3200 });
    }
}

struct SessionContext<'a> {
    address: SocketAddr,
    tls: &'a Credentials,
    server_name: &'a str,
    server_id: &'a str,
    id: &'a str,
    instance: &'a str,
    control: &'a Shared,
    backoff: &'a mut u64,
    reload: &'a AtomicBool,
    transfer: Option<&'a flowra_store::transfer::Metrics>,
    exchange: &'a Option<Arc<Network>>,
    plugins: &'a Option<Arc<Mutex<PluginStore>>>,
}

async fn send_out(tx: &mpsc::Sender<Message>, message: Message) -> Result<()> {
    match timeout(LEASE, tx.send(message)).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(_)) => Err("disconnected"),
        Err(_) => Err("backpressure"),
    }
}

async fn session(
    context: SessionContext<'_>,
    worker: &mut WorkerState,
    resources: Option<&Resources>,
) -> Result<()> {
    let SessionContext {
        address,
        tls,
        server_name,
        server_id,
        id,
        instance,
        control,
        backoff,
        reload,
        transfer,
        exchange,
        plugins,
    } = context;
    let _ = (exchange, plugins);
    let deadline = Instant::now() + HANDSHAKE;
    let connector = tls.client()?;
    let name = crate::transport::server_name(server_name)?;
    let mut stream = before(deadline, async {
        let socket = TcpStream::connect(address)
            .await
            .map_err(|_| "connect_failed")?;
        socket.set_nodelay(true).map_err(|_| "socket_error")?;
        let stream = connector
            .connect(name, socket)
            .await
            .map_err(|_| "tls_rejected")?;
        let peer = stream
            .get_ref()
            .1
            .peer_certificates()
            .and_then(|chain| chain.first())
            .ok_or("missing_certificate")?
            .as_ref()
            .to_vec();
        tls.verify_peer(
            &peer,
            server_id,
            flowra_security::pki::NodeRole::Coordinator,
        )?;
        Ok(stream)
    })
    .await?;
    // Start the local lease at send time so a late ACK cannot extend it.
    let mut sent = Instant::now();
    before(
        deadline,
        write_register(
            &mut stream,
            wire::Message::Register {
                node_id: id.to_owned(),
                instance: instance.to_owned(),
                min_version: VERSION,
                max_version: VERSION,
                resources: resources.cloned(),
                resume: worker.session.as_ref().map(|session| Resume {
                    session: session.clone(),
                }),
            },
        ),
    )
    .await?;
    let (session, conn, resumed, server_seq, worker_seq, result_seq, pending) =
        match before(deadline, wire::read(&mut stream)).await? {
            Message::Registered {
                version,
                session,
                conn,
                lease_ms,
                heartbeat_ms,
                resumed,
                server_seq,
                worker_seq,
                result_seq,
                pending,
            } if version == VERSION
                && lease_ms == LEASE.as_millis() as u64
                && heartbeat_ms == wire::HEARTBEAT_MS
                && crate::config::valid_id(&session)
                && crate::config::valid_id(&conn) =>
            {
                (
                    session, conn, resumed, server_seq, worker_seq, result_seq, pending,
                )
            }
            Message::Rejected {
                reason: Rejection::AlreadyOnline,
            } => return Err("already_online"),
            Message::Rejected {
                reason: Rejection::IdentityMismatch,
            } => return Err("identity_mismatch"),
            Message::Rejected {
                reason: Rejection::IncompatibleVersion,
            } => return Err("incompatible_version"),
            Message::Rejected {
                reason: Rejection::Backpressure,
            } => return Err("backpressure"),
            _ => return Err("registration_failed"),
        };
    let registered_at_ns = unix_ns();
    if !resumed || worker.session.as_deref() != Some(session.as_str()) {
        // A new session must not inherit stale allocations, results or
        // counters from the previous connection.
        worker.reset(resources, exchange, plugins, "new_session");
        worker.session = Some(session.clone());
    } else {
        worker.session = Some(session.clone());
    }
    *backoff = 100;
    worker.heartbeat_seq = worker_seq;
    worker.result_seq = result_seq;
    worker.last_server_seq = if pending.is_some() {
        server_seq.saturating_sub(1)
    } else {
        server_seq
    };
    let mut expires = sent + LEASE;
    let local_execution = worker.execution();
    let lease = Lease::register(
        control.clone(),
        id.into(),
        instance.into(),
        session.clone(),
        conn.clone(),
        expires,
        resources.cloned(),
        local_execution,
    )
    .ok_or("expired")?;
    lease.with_online(|online| {
        online.seq = worker_seq;
        online.server_seq = server_seq;
        online.result_seq = result_seq;
    });
    control.lock().unwrap().last_error = None;
    let (mut reader_half, mut writer_half) = tokio::io::split(stream);
    let (out_tx, mut out_rx) = mpsc::channel::<Message>(OUTBOUND_CAPACITY);
    let (in_tx, mut in_rx) =
        mpsc::channel::<std::result::Result<Message, &'static str>>(INBOUND_CAPACITY);
    let reader = tokio::spawn(async move {
        loop {
            let outcome = timeout(LEASE, wire::read(&mut reader_half)).await;
            let (sent, stop) = match outcome {
                Ok(Ok(message)) => (in_tx.send(Ok(message)).await, false),
                Ok(Err(reason)) => (in_tx.send(Err(reason)).await, true),
                Err(_) => (in_tx.send(Err("timeout")).await, true),
            };
            if sent.is_err() || stop {
                break;
            }
        }
    });
    let mut writer = tokio::spawn(async move {
        loop {
            let Some(message) = out_rx.recv().await else {
                return Err("disconnected");
            };
            timeout(LEASE, wire::write(&mut writer_half, &message))
                .await
                .map_err(|_| "write_timeout")??;
        }
    });
    let result: Result<()> = async {
        let mut last_ack = Instant::now();
        let mut last_ack_seq = 0_u64;
        let mut pending_progress: BTreeSet<Allocation> = BTreeSet::new();
        let mut heartbeat =
            tokio::time::interval_at(Instant::now(), Duration::from_millis(wire::HEARTBEAT_MS));
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let completion = worker.executor.as_ref().map(Executor::completion_notify);
        let mut initial = pending;
        loop {
            if let Some(instruction) = initial.take() {
                handle_dispatch(
                    worker,
                    &lease,
                    &out_tx,
                    id,
                    &session,
                    &conn,
                    instruction,
                    Some(registered_at_ns),
                )
                .await?;
                continue;
            }
            tokio::select! {
                biased;
                joined = &mut writer => {
                    return match joined {
                        Ok(Err(reason)) => Err(reason),
                        Ok(Ok(())) => Err("disconnected"),
                        Err(_) => Err("writer_failed"),
                    };
                }
                frame = in_rx.recv() => {
                    let Some(frame) = frame else {
                        return Err("disconnected");
                    };
                    let message = match frame {
                        Ok(message) => message,
                        Err(reason) => return Err(reason),
                    };
                    last_ack = Instant::now();
                    expires = last_ack + LEASE;
                    if let Some(executor) = worker.executor.as_ref() {
                        executor.renew(expires);
                    }
                    match message {
                        Message::HeartbeatAck {
                            session: got_session,
                            conn: got_conn,
                            seq,
                            server_seq: _,
                        } => {
                            if got_session != session || got_conn != conn {
                                return Err("invalid_session");
                            }
                            if seq > worker.heartbeat_seq {
                                return Err("out_of_order_ack");
                            }
                            if seq > last_ack_seq {
                                last_ack_seq = seq;
                            }
                        }
                        Message::ResultAck {
                            session: got_session,
                            conn: got_conn,
                            instruction_id,
                            server_seq: _,
                        } => {
                            if got_session != session || got_conn != conn {
                                return Err("invalid_session");
                            }
                            if !worker.results.contains_key(&instruction_id) {
                                return Err("unknown_ack");
                            }
                            worker.ack_result(&instruction_id);
                        }
                        Message::Dispatch {
                            session: got_session,
                            conn: got_conn,
                            instruction,
                        } => {
                            if got_session != session || got_conn != conn {
                                return Err("invalid_session");
                            }
                            handle_dispatch(
                                worker,
                                &lease,
                                &out_tx,
                                id,
                                &session,
                                &conn,
                                instruction,
                                Some(unix_ns()),
                            )
                            .await?;
                        }
                        Message::Rejected { reason } => {
                            return Err(match reason {
                                Rejection::IdentityMismatch => "identity_mismatch",
                                Rejection::IncompatibleVersion => "incompatible_version",
                                Rejection::AlreadyOnline => "already_online",
                                Rejection::InvalidHeartbeat => "invalid_heartbeat",
                                Rejection::InvalidMessage => "invalid_message",
                                Rejection::Backpressure => "backpressure",
                            });
                        }
                        _ => return Err("invalid_message"),
                    }
                }
                _ = heartbeat.tick() => {
                    if reload.swap(false, Ordering::Acquire) {
                        return Err("reload_requested");
                    }
                    if last_ack.elapsed() > LEASE {
                        return Err("lease_expired");
                    }
                    // Flush coalesced plugin completion hints first.
                    let queued: Vec<Allocation> = pending_progress.iter().cloned().collect();
                    for allocation in queued {
                        let message = Message::Progress {
                            session: session.clone(),
                            conn: conn.clone(),
                            allocation: allocation.clone(),
                        };
                        match out_tx.try_send(message) {
                            Ok(()) => {
                                pending_progress.remove(&allocation);
                            }
                            Err(mpsc::error::TrySendError::Full(_)) => break,
                            Err(mpsc::error::TrySendError::Closed(_)) => {
                                return Err("disconnected");
                            }
                        }
                    }
                    worker.heartbeat_seq = worker.heartbeat_seq.saturating_add(1);
                    let seq = worker.heartbeat_seq;
                    let execution = worker.execution();
                    let transfer_sample = transfer.map(|metrics| metrics.sample());
                    sent = Instant::now();
                    expires = sent + LEASE;
                    if lease.renew(seq, expires).is_err() {
                        return Err("expired");
                    }
                    let local_execution = execution.clone();
                    lease.with_online(|online| {
                        online.seq = seq;
                        online.execution = local_execution;
                        online.resources = resources.cloned();
                    });
                    let message = Message::Heartbeat {
                        session: session.clone(),
                        conn: conn.clone(),
                        seq,
                        execution,
                        transfer: transfer_sample,
                    };
                    match out_tx.try_send(message) {
                        Ok(()) => {}
                        Err(mpsc::error::TrySendError::Full(_)) => {
                            return Err("backpressure");
                        }
                        Err(mpsc::error::TrySendError::Closed(_)) => {
                            return Err("disconnected");
                        }
                    }
                    if let Some(executor) = worker.executor.as_ref() {
                        executor.renew(expires);
                    }
                }
                _ = async {
                    match &completion {
                        Some(notify) => notify.notified().await,
                        None => std::future::pending::<()>().await,
                    }
                } => {
                    if let Some(executor) = worker.executor.as_mut() {
                        let completed = executor.take_completed();
                        for allocation in completed {
                            let message = Message::Progress {
                                session: session.clone(),
                                conn: conn.clone(),
                                allocation: allocation.clone(),
                            };
                            match out_tx.try_send(message) {
                                Ok(()) => {}
                                Err(mpsc::error::TrySendError::Full(_)) => {
                                    pending_progress.insert(allocation);
                                }
                                Err(mpsc::error::TrySendError::Closed(_)) => {
                                    return Err("disconnected");
                                }
                            }
                        }
                    }
                }
            }
            if Instant::now() >= expires {
                return Err("expired");
            }
        }
    }
    .await;
    reader.abort();
    writer.abort();
    if result.is_ok() {
        *backoff = 100;
    }
    result
}

async fn write_register(
    stream: &mut tokio_rustls::client::TlsStream<TcpStream>,
    message: Message,
) -> Result<()> {
    wire::write(stream, &message).await
}

#[allow(clippy::too_many_arguments)]
async fn handle_dispatch(
    worker: &mut WorkerState,
    lease: &Lease,
    out_tx: &mpsc::Sender<Message>,
    id: &str,
    session: &str,
    conn: &str,
    instruction: Instruction,
    received_at_ns: Option<u64>,
) -> Result<()> {
    if let Some(receipts) = worker.results.get(&instruction.instruction_id).cloned() {
        // Duplicate delivery of an already applied batch (e.g. the Result was
        // lost during a reconnect). Replay the cached outcome without invoking
        // the Executor again, so a plugin can never be started twice.
        worker.last_server_seq = worker.last_server_seq.max(instruction.seq);
        worker.result_seq = worker.result_seq.saturating_add(1);
        let execution = worker.execution();
        return send_out(
            out_tx,
            Message::Result {
                session: session.to_owned(),
                conn: conn.to_owned(),
                seq: worker.result_seq,
                instruction_id: instruction.instruction_id,
                receipts,
                execution,
                received_at_ns: None,
                applied_at_ns: None,
            },
        )
        .await;
    }
    if instruction.seq != worker.last_server_seq.saturating_add(1) {
        return Err("out_of_order_dispatch");
    }
    worker.last_server_seq = instruction.seq;
    let receipts = {
        let Some(executor) = worker.executor.as_mut() else {
            return Err("unexpected_dispatch");
        };
        executor.apply_for(id, session, instruction.orders.clone())?
    };
    worker.cache_result(instruction.instruction_id.clone(), receipts.clone());
    let applied_at_ns = Some(unix_ns());
    worker.result_seq = worker.result_seq.saturating_add(1);
    let execution = worker.execution();
    lease.with_online(|online| {
        online.execution = execution.clone();
    });
    send_out(
        out_tx,
        Message::Result {
            session: session.to_owned(),
            conn: conn.to_owned(),
            seq: worker.result_seq,
            instruction_id: instruction.instruction_id,
            receipts,
            execution,
            received_at_ns,
            applied_at_ns,
        },
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dispatch::{Action, Allocation, Order, UnitResources};

    #[test]
    fn duplicate_instruction_replays_cached_result_without_restarting() {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
            .block_on(async {
                let resources = Resources {
                    slots: 1,
                    capabilities: vec!["probe".into()],
                    exchange_peers: vec![],
                    plugins: Default::default(),
                    pool: "default".into(),
                    labels: Default::default(),
                    cpu_millis: 1000,
                    memory_mib: 1024,
                };
                let executor = Executor::new(resources.clone(), None, None);
                let mut worker = WorkerState {
                    executor: Some(executor),
                    host: None,
                    agent: json!({"name": "flowra", "version": env!("CARGO_PKG_VERSION")}),
                    session: Some("session".into()),
                    heartbeat_seq: 0,
                    result_seq: 0,
                    last_server_seq: 0,
                    results: BTreeMap::new(),
                    order: VecDeque::new(),
                };
                let state: Shared = Shared::default();
                let lease = Lease::register(
                    state,
                    "worker-a".into(),
                    "instance".into(),
                    "session".into(),
                    "conn".into(),
                    Instant::now() + LEASE,
                    Some(resources.clone()),
                    None,
                )
                .unwrap();
                let (tx, mut rx) = mpsc::channel::<Message>(8);
                let allocation = Allocation {
                    run_id: "run".into(),
                    generation: 1,
                    unit: 0,
                };
                let instruction = Instruction {
                    instruction_id: "session-1".into(),
                    seq: 1,
                    orders: vec![
                        Order {
                            allocation: allocation.clone(),
                            action: Action::Reserve {
                                capability: "probe".into(),
                                resources: UnitResources::default(),
                            },
                        },
                        Order {
                            allocation,
                            action: Action::Start,
                        },
                    ],
                    urgent: false,
                    sent_at_ns: 0,
                };
                handle_dispatch(
                    &mut worker,
                    &lease,
                    &tx,
                    "worker-a",
                    "session",
                    "conn",
                    instruction.clone(),
                    Some(1),
                )
                .await
                .unwrap();
                let first = match rx.recv().await.unwrap() {
                    Message::Result {
                        seq,
                        instruction_id,
                        receipts,
                        received_at_ns,
                        applied_at_ns,
                        ..
                    } => {
                        assert_eq!(seq, 1);
                        assert_eq!(instruction_id, "session-1");
                        assert_eq!(received_at_ns, Some(1));
                        assert!(applied_at_ns.is_some());
                        receipts
                    }
                    other => panic!("unexpected frame: {other:?}"),
                };
                assert_eq!(first.len(), 2);
                let health = worker.executor.as_ref().unwrap().health();
                assert_eq!(health["starts"], 1);
                assert_eq!(health["free"]["slots"], 0);

                // The same instruction id is delivered again (duplicate
                // dispatch after an unacknowledged result): the Worker must
                // replay the cached receipts without touching the Executor.
                handle_dispatch(
                    &mut worker,
                    &lease,
                    &tx,
                    "worker-a",
                    "session",
                    "conn",
                    instruction,
                    None,
                )
                .await
                .unwrap();
                let second = match rx.recv().await.unwrap() {
                    Message::Result {
                        seq,
                        instruction_id,
                        receipts,
                        received_at_ns,
                        applied_at_ns,
                        ..
                    } => {
                        assert_eq!(seq, 2);
                        assert_eq!(instruction_id, "session-1");
                        assert_eq!(received_at_ns, None);
                        assert_eq!(applied_at_ns, None);
                        receipts
                    }
                    other => panic!("unexpected frame: {other:?}"),
                };
                assert_eq!(
                    serde_json::to_value(&first).unwrap(),
                    serde_json::to_value(&second).unwrap()
                );
                let health = worker.executor.as_ref().unwrap().health();
                assert_eq!(health["starts"], 1, "duplicate dispatch restarted work");
                assert_eq!(health["free"]["slots"], 0);
            });
    }
}
