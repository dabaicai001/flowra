use super::exchange::Network;
use super::tls::Credentials;
use super::wire::{Message, Rejection, VERSION, read, write};
use super::{HANDSHAKE, LEASE, Lease, Result, Shared, before};
use crate::dispatch::{Action, Executor, Outcome, PLUGIN, Resources};
use crate::plugin::PluginStore;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::time::{Instant, sleep, sleep_until};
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
    } = setup;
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
        }
        let result = session(
            SessionContext {
                address: endpoint.address,
                tls: &tls,
                server_name: &endpoint.server_name,
                server_id: &endpoint.server_id,
                id: &id,
                instance: &instance,
                state: &state,
                backoff: &mut backoff,
                reload: &reload,
                transfer: transfer.as_deref(),
            },
            resources
                .as_ref()
                .map(|r| Executor::new(r.clone(), exchange.clone(), plugins.clone())),
        )
        .await;
        state.lock().unwrap().last_error = result.err();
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
    state: &'a Shared,
    backoff: &'a mut u64,
    reload: &'a AtomicBool,
    transfer: Option<&'a flowra_store::transfer::Metrics>,
}

async fn session(context: SessionContext<'_>, mut executor: Option<Executor>) -> Result<()> {
    let SessionContext {
        address,
        tls,
        server_name,
        server_id,
        id,
        instance,
        state,
        backoff,
        reload,
        transfer,
    } = context;
    let resources = executor.as_ref().map(Executor::resources);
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
    let protocol = resources.map_or(VERSION, Resources::protocol);
    let max_version = if protocol == crate::dispatch::PLUGIN_PROTOCOL && transfer.is_some() {
        super::wire::TRANSFER_POLL
    } else {
        protocol
    };
    before(
        deadline,
        write(
            &mut stream,
            &Message::Register {
                node_id: id.to_owned(),
                instance: instance.to_owned(),
                min_version: protocol,
                max_version,
                resources: resources.cloned(),
            },
        ),
    )
    .await?;
    let (session, negotiated) = match before(deadline, read(&mut stream)).await? {
        Message::Registered {
            version,
            session,
            lease_ms,
        } if (protocol..=max_version).contains(&version)
            && lease_ms == LEASE.as_millis() as u64
            && crate::config::valid_id(&session) =>
        {
            (session, version)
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
        _ => return Err("registration_failed"),
    };
    let mut expires = sent + LEASE;
    let lease = Lease::register(
        state.clone(),
        id.into(),
        instance.into(),
        session.clone(),
        expires,
        resources.cloned(),
        executor.as_ref().map(Executor::health),
    )
    .ok_or("expired")?;
    state.lock().unwrap().last_error = None;
    let interval = if executor.is_some() {
        Duration::from_millis(200)
    } else {
        LEASE / 3
    };
    let mut results = vec![];
    let mut expedite = false;
    for seq in 1..=u64::MAX {
        if reload.swap(false, Ordering::Acquire) {
            return Err("reload_requested");
        }
        if let Some(worker) = executor.as_mut() {
            // Keep the ordinary idle poll and lease. A reservation, terminal
            // receipt or task completion can advance a poll, never overlap it.
            if !expedite {
                let _ = tokio::time::timeout_at(sent + interval, worker.plugin_finished()).await;
            }
            let earliest = sent + Duration::from_millis(5);
            if Instant::now() < earliest {
                sleep_until(earliest).await;
            }
        } else {
            sleep_until(sent + interval).await;
        }
        sent = Instant::now();
        if sent >= expires {
            return Err("expired");
        }
        let request = if executor.is_some() {
            Message::Poll {
                session: session.clone(),
                seq,
                results: std::mem::take(&mut results),
                transfer: transfer
                    .filter(|_| negotiated == super::wire::TRANSFER_POLL)
                    .map(|m| m.sample()),
            }
        } else {
            Message::Heartbeat {
                session: session.clone(),
                seq,
            }
        };
        before(expires, write(&mut stream, &request)).await?;
        let reply = before(expires, read(&mut stream)).await?;
        expires = sent + LEASE;
        lease.renew(seq, expires)?;
        match reply {
            Message::Ack {
                session: ack,
                seq: n,
            } if executor.is_none() && ack == session && n == seq => {}
            Message::Batch {
                session: ack,
                seq: n,
                orders,
            } if ack == session && n == seq => {
                let worker = executor.as_mut().ok_or("unexpected_batch")?;
                worker.renew(expires);
                let reserving_plugin = orders.iter().any(|order| {
                    matches!(&order.action, Action::Reserve { capability, .. } if capability == PLUGIN)
                });
                results = worker.apply_for(id, &session, orders)?;
                expedite = reserving_plugin
                    || results.iter().any(|receipt| {
                        matches!(
                            receipt.outcome,
                            Outcome::Completed { .. } | Outcome::PluginFailed { .. }
                        )
                    });
                let mut status = state.lock().unwrap();
                let online = status.online.get_mut(id).ok_or("expired")?;
                online.execution = Some(worker.health());
            }
            _ => return Err("invalid_ack"),
        }
        *backoff = 100;
    }
    Err("sequence_exhausted")
}
