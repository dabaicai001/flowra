use super::tls::ServerAssets;
use super::wire::{Message, Rejection, VERSION, read, write};
use super::{Dispatch, HANDSHAKE, LEASE, Lease, Result, Shared, before, identifier};
use crate::dispatch::{Resources, matches_batch};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio::time::{Instant, sleep};
use tokio_rustls::server::TlsStream;

pub(super) async fn serve(
    listener: TcpListener,
    assets: ServerAssets,
    state: Shared,
    dispatch: Option<Dispatch>,
    leadership: Option<crate::leadership::Deadline>,
) {
    let slots = Arc::new(Semaphore::new(64));
    let assets = Arc::new(assets);
    loop {
        let Ok((socket, _)) = listener.accept().await else {
            sleep(Duration::from_millis(100)).await;
            continue;
        };
        let Ok(permit) = slots.clone().try_acquire_owned() else {
            state.lock().unwrap().last_error = Some("connection_limit");
            continue;
        };
        let (assets, state) = (assets.clone(), state.clone());
        let dispatcher = dispatch.clone();
        let leader = leadership.clone();
        tokio::spawn(async move {
            let _permit = permit;
            if let Err(reason) = handle(socket, &assets, state.clone(), dispatcher, leader).await {
                state.lock().unwrap().last_error = Some(reason);
            }
        });
    }
}

async fn reject(stream: &mut TlsStream<TcpStream>, reason: Rejection) -> Result<()> {
    write(stream, &Message::Rejected { reason }).await?;
    Err(match reason {
        Rejection::AlreadyOnline => "already_online",
        Rejection::IdentityMismatch => "identity_mismatch",
        Rejection::IncompatibleVersion => "incompatible_version",
        Rejection::InvalidHeartbeat => "invalid_heartbeat",
        Rejection::InvalidMessage => "invalid_message",
    })
}

async fn handle(
    socket: TcpStream,
    assets: &ServerAssets,
    state: Shared,
    dispatch: Option<Dispatch>,
    leadership: Option<crate::leadership::Deadline>,
) -> Result<()> {
    socket.set_nodelay(true).map_err(|_| "socket_error")?;
    let deadline = Instant::now() + HANDSHAKE;
    // Re-read certificate, key, peer trust bundles and revocations for each
    // incoming handshake so atomic rotation applies without a restart.
    let tls = assets.acceptor()?;
    let pins = assets.pins()?;
    let mut stream = before(deadline, async {
        tls.accept(socket).await.map_err(|_| "tls_rejected")
    })
    .await?;
    let Message::Register {
        node_id,
        instance,
        min_version,
        max_version,
        resources,
    } = before(deadline, read(&mut stream)).await?
    else {
        return before(deadline, reject(&mut stream, Rejection::InvalidMessage)).await;
    };
    let peer = stream
        .get_ref()
        .1
        .peer_certificates()
        .and_then(|chain| chain.first())
        .ok_or("missing_certificate")?
        .as_ref()
        .to_vec();
    if !crate::config::valid_id(&instance)
        || !pins
            .get(&node_id)
            .is_some_and(|certs| certs.iter().any(|cert| cert.as_ref() == peer.as_slice()))
        || assets.verify_peer(&node_id, &peer).is_err()
    {
        return before(deadline, reject(&mut stream, Rejection::IdentityMismatch)).await;
    }
    let base = resources.as_ref().map_or(VERSION, Resources::protocol);
    let version = if base == crate::dispatch::PLUGIN_PROTOCOL
        && (min_version..=max_version).contains(&super::wire::TRANSFER_POLL)
    {
        super::wire::TRANSFER_POLL
    } else {
        base
    };
    if resources.as_ref().is_some_and(|r| !r.valid()) {
        return before(deadline, reject(&mut stream, Rejection::InvalidMessage)).await;
    }
    if !(min_version..=max_version).contains(&version) || (version != VERSION && dispatch.is_none())
    {
        return before(
            deadline,
            reject(&mut stream, Rejection::IncompatibleVersion),
        )
        .await;
    }
    if let Some(leader) = &leadership {
        leader.check()?;
    }
    let session = identifier()?;
    let mut expires = Instant::now() + LEASE;
    let Some(lease) = Lease::register(
        state,
        node_id,
        instance,
        session.clone(),
        expires,
        resources,
        None,
    ) else {
        return before(deadline, reject(&mut stream, Rejection::AlreadyOnline)).await;
    };
    before(
        deadline,
        write(
            &mut stream,
            &Message::Registered {
                version,
                session: session.clone(),
                lease_ms: LEASE.as_millis() as u64,
            },
        ),
    )
    .await?;
    let mut previous = Vec::new();
    loop {
        let (received, seq, results, sample) = match before(expires, read(&mut stream)).await? {
            Message::Heartbeat { session, seq } if version == VERSION => (session, seq, None, None),
            Message::Poll {
                session,
                seq,
                results,
                transfer,
            } if version != VERSION
                && (version == super::wire::TRANSFER_POLL) == transfer.is_some()
                && matches_batch(&previous, &results) =>
            {
                (session, seq, Some(results), transfer)
            }
            _ => return before(expires, reject(&mut stream, Rejection::InvalidMessage)).await,
        };
        let next = Instant::now() + LEASE;
        if received != session || lease.renew(seq, next).is_err() {
            return before(expires, reject(&mut stream, Rejection::InvalidHeartbeat)).await;
        }
        expires = next;
        if let Some(sample) = sample
            && let Some(online) = lease.state.lock().unwrap().online.get_mut(&lease.id)
            && online.session == session
        {
            online.execution = Some(serde_json::json!({"transfer":sample}));
        }
        let reply = if let Some(results) = results {
            let scheduler = dispatch.as_ref().ok_or("dispatch_unavailable")?;
            let orders = before(
                expires,
                scheduler.poll(lease.id.clone(), session.clone(), results),
            )
            .await?;
            previous = orders.clone();
            Message::Batch {
                session: session.clone(),
                seq,
                orders,
            }
        } else {
            Message::Ack {
                session: session.clone(),
                seq,
            }
        };
        if let Some(leader) = &leadership {
            leader.check()?;
        }
        before(expires, write(&mut stream, &reply)).await?;
    }
}
