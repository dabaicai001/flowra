use super::tls::Pins;
use super::wire::{Message, Rejection, VERSION, read, write};
use super::{Dispatch, HANDSHAKE, LEASE, Lease, Result, Shared, before, identifier};
use crate::dispatch::{PROTOCOL, matches_batch};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio::time::{Instant, sleep};
use tokio_rustls::{TlsAcceptor, server::TlsStream};

pub(super) async fn serve(
    listener: TcpListener,
    acceptor: TlsAcceptor,
    pins: Pins,
    state: Shared,
    dispatch: Option<Dispatch>,
) {
    let slots = Arc::new(Semaphore::new(64));
    let pins = Arc::new(pins);
    loop {
        let Ok((socket, _)) = listener.accept().await else {
            sleep(Duration::from_millis(100)).await;
            continue;
        };
        let Ok(permit) = slots.clone().try_acquire_owned() else {
            state.lock().unwrap().last_error = Some("connection_limit");
            continue;
        };
        let (tls, pins, state) = (acceptor.clone(), pins.clone(), state.clone());
        let dispatcher = dispatch.clone();
        tokio::spawn(async move {
            let _permit = permit;
            if let Err(reason) = handle(socket, tls, &pins, state.clone(), dispatcher).await {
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
    tls: TlsAcceptor,
    pins: &Pins,
    state: Shared,
    dispatch: Option<Dispatch>,
) -> Result<()> {
    socket.set_nodelay(true).map_err(|_| "socket_error")?;
    let deadline = Instant::now() + HANDSHAKE;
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
        .ok_or("missing_certificate")?;
    if pins.get(&node_id) != Some(peer) || !crate::config::valid_id(&instance) {
        return before(deadline, reject(&mut stream, Rejection::IdentityMismatch)).await;
    }
    let version = if resources.is_some() {
        PROTOCOL
    } else {
        VERSION
    };
    if resources.as_ref().is_some_and(|r| !r.valid()) {
        return before(deadline, reject(&mut stream, Rejection::InvalidMessage)).await;
    }
    if !(min_version..=max_version).contains(&version)
        || (version == PROTOCOL && dispatch.is_none())
    {
        return before(
            deadline,
            reject(&mut stream, Rejection::IncompatibleVersion),
        )
        .await;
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
        let (received, seq, results) = match before(expires, read(&mut stream)).await? {
            Message::Heartbeat { session, seq } if version == VERSION => (session, seq, None),
            Message::Poll {
                session,
                seq,
                results,
            } if version == PROTOCOL && matches_batch(&previous, &results) => {
                (session, seq, Some(results))
            }
            _ => return before(expires, reject(&mut stream, Rejection::InvalidMessage)).await,
        };
        let next = Instant::now() + LEASE;
        if received != session || lease.renew(seq, next).is_err() {
            return before(expires, reject(&mut stream, Rejection::InvalidHeartbeat)).await;
        }
        expires = next;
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
        before(expires, write(&mut stream, &reply)).await?;
    }
}
