use super::wire::{Message, Rejection, VERSION, read, write};
use super::{HANDSHAKE, LEASE, Lease, Result, Shared, before};
use std::net::SocketAddr;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::time::{Instant, sleep, sleep_until};
use tokio_rustls::{TlsConnector, rustls::pki_types::ServerName};

pub(super) async fn connect(
    address: SocketAddr,
    tls: TlsConnector,
    id: String,
    instance: String,
    state: Shared,
) {
    let mut backoff = 100_u64;
    loop {
        let result = session(address, &tls, &id, &instance, &state, &mut backoff).await;
        state.lock().unwrap().last_error = result.err();
        let jitter = getrandom::u64().unwrap_or_default() % (backoff / 2);
        sleep(Duration::from_millis(backoff + jitter)).await;
        backoff = (backoff * 2).min(3200);
    }
}

async fn session(
    address: SocketAddr,
    tls: &TlsConnector,
    id: &str,
    instance: &str,
    state: &Shared,
    backoff: &mut u64,
) -> Result<()> {
    let deadline = Instant::now() + HANDSHAKE;
    let mut stream = before(deadline, async {
        let socket = TcpStream::connect(address)
            .await
            .map_err(|_| "connect_failed")?;
        socket.set_nodelay(true).map_err(|_| "socket_error")?;
        let name = ServerName::try_from("localhost").map_err(|_| "invalid_server_name")?;
        tls.connect(name, socket).await.map_err(|_| "tls_rejected")
    })
    .await?;
    // Start the local lease at send time so a late ACK cannot extend it.
    let mut sent = Instant::now();
    before(
        deadline,
        write(
            &mut stream,
            &Message::Register {
                node_id: id.to_owned(),
                instance: instance.to_owned(),
                min_version: VERSION,
                max_version: VERSION,
            },
        ),
    )
    .await?;
    let session = match before(deadline, read(&mut stream)).await? {
        Message::Registered {
            version: VERSION,
            session,
            lease_ms,
        } if lease_ms == LEASE.as_millis() as u64 && crate::config::valid_id(&session) => session,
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
    )
    .ok_or("expired")?;
    state.lock().unwrap().last_error = None;
    for seq in 1..=u64::MAX {
        sleep_until(sent + LEASE / 3).await;
        sent = Instant::now();
        if sent >= expires {
            return Err("expired");
        }
        before(
            expires,
            write(
                &mut stream,
                &Message::Heartbeat {
                    session: session.clone(),
                    seq,
                },
            ),
        )
        .await?;
        match before(expires, read(&mut stream)).await? {
            Message::Ack {
                session: ack,
                seq: n,
            } if ack == session && n == seq => {}
            _ => return Err("invalid_ack"),
        }
        expires = sent + LEASE;
        lease.renew(seq, expires)?;
        *backoff = 100;
    }
    Err("sequence_exhausted")
}
