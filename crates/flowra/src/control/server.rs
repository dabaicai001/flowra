use super::tls::ServerAssets;
use super::wire::{
    self, INBOUND_CAPACITY, Instruction, MAX_INFLIGHT, Message, OUTBOUND_CONTROL_CAPACITY,
    OUTBOUND_DISPATCH_CAPACITY, Rejection, VERSION,
};
use super::{
    ControlMetrics, Dispatch, HANDSHAKE, LEASE, Lease, Result, Shared, before, identifier, unix_ns,
};
use crate::dispatch::{Action, matches_batch};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncWrite;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, mpsc};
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
            if let Err(reason) = handle(socket, &assets, state.clone(), dispatcher, leader).await
                && reason != "session_replaced"
            {
                let mut status = state.lock().unwrap();
                status.last_error = Some(reason);
                status.metrics.error();
            }
        });
    }
}

async fn reject(stream: &mut TlsStream<TcpStream>, reason: Rejection) -> Result<()> {
    write_rejection(stream, reason).await?;
    Err(match reason {
        Rejection::AlreadyOnline => "already_online",
        Rejection::IdentityMismatch => "identity_mismatch",
        Rejection::IncompatibleVersion => "incompatible_version",
        Rejection::InvalidHeartbeat => "invalid_heartbeat",
        Rejection::InvalidMessage => "invalid_message",
        Rejection::Backpressure => "backpressure",
    })
}

async fn write_rejection(stream: &mut TlsStream<TcpStream>, reason: Rejection) -> Result<()> {
    wire::write(stream, &Message::Rejected { reason }).await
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
        resume,
    } = before(deadline, wire::read(&mut stream)).await?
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
    if resources.as_ref().is_some_and(|r| !r.valid()) {
        return before(deadline, reject(&mut stream, Rejection::InvalidMessage)).await;
    }
    // Only the full-duplex protocol is accepted. Every older Worker version
    // (v1-v9 request/response polling) is rejected explicitly; there is no
    // downgrade, long-poll, or heartbeat-only fallback for resource Workers.
    let version = VERSION;
    if !(min_version..=max_version).contains(&version) {
        eprintln!(
            "{}",
            serde_json::json!({"event":"control_rejected","reason":"incompatible_version",
                "node":node_id,"minVersion":min_version,"maxVersion":max_version})
        );
        return before(
            deadline,
            reject(&mut stream, Rejection::IncompatibleVersion),
        )
        .await;
    }
    if resources.is_some() && dispatch.is_none() {
        return before(
            deadline,
            reject(&mut stream, Rejection::IncompatibleVersion),
        )
        .await;
    }
    if let Some(leader) = &leadership {
        leader.check()?;
    }
    let conn = identifier()?;
    let expires = Instant::now() + LEASE;
    let (lease, pending, server_seq, session, was_resumed) = if let Some(previous) = resume {
        match Lease::resume(
            state.clone(),
            node_id.clone(),
            instance.clone(),
            previous.session,
            conn.clone(),
            expires,
            resources.clone(),
        ) {
            Some((lease, pending, server_seq)) => {
                let session = lease.session.clone();
                (lease, pending, server_seq, session, true)
            }
            None => {
                let session = identifier()?;
                let Some(lease) = Lease::register(
                    state.clone(),
                    node_id.clone(),
                    instance.clone(),
                    session.clone(),
                    conn.clone(),
                    expires,
                    resources.clone(),
                    None,
                ) else {
                    return before(deadline, reject(&mut stream, Rejection::AlreadyOnline)).await;
                };
                (lease, None, 0, session, false)
            }
        }
    } else {
        let session = identifier()?;
        let Some(lease) = Lease::register(
            state.clone(),
            node_id.clone(),
            instance.clone(),
            session.clone(),
            conn.clone(),
            expires,
            resources.clone(),
            None,
        ) else {
            return before(deadline, reject(&mut stream, Rejection::AlreadyOnline)).await;
        };
        (lease, None, 0, session, false)
    };
    let (worker_seq, result_seq) = lease
        .with_online(|online| (online.seq, online.result_seq))
        .unwrap_or((0, 0));
    lease.observe_protocol(min_version, max_version);
    before(
        deadline,
        wire::write(
            &mut stream,
            &Message::Registered {
                version,
                session: session.clone(),
                conn: conn.clone(),
                lease_ms: LEASE.as_millis() as u64,
                heartbeat_ms: wire::HEARTBEAT_MS,
                resumed: was_resumed,
                server_seq,
                worker_seq,
                result_seq,
                pending: pending.clone(),
            },
        ),
    )
    .await?;
    run_session(
        stream, lease, dispatch, leadership, node_id, session, conn, pending, server_seq,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn run_session(
    stream: TlsStream<TcpStream>,
    lease: Lease,
    dispatch: Option<Dispatch>,
    leadership: Option<crate::leadership::Deadline>,
    node_id: String,
    session: String,
    conn: String,
    pending: Option<Instruction>,
    server_seq: u64,
) -> Result<()> {
    let wake = lease
        .with_online(|online| online.wake.clone())
        .ok_or("expired")?;
    let metrics = lease
        .state
        .lock()
        .map(|status| status.metrics.clone())
        .unwrap_or_default();
    let stop = lease
        .with_online(|online| online.stop.clone())
        .ok_or("expired")?;
    let (mut reader_half, mut writer_half) = tokio::io::split(stream);
    let (inbound_tx, mut inbound_rx) =
        mpsc::channel::<std::result::Result<Message, &'static str>>(INBOUND_CAPACITY);
    let (control_tx, mut control_rx) = mpsc::channel::<Message>(OUTBOUND_CONTROL_CAPACITY);
    let (dispatch_tx, mut dispatch_rx) = mpsc::channel::<Message>(OUTBOUND_DISPATCH_CAPACITY);
    let reader = tokio::spawn(async move {
        loop {
            let outcome = tokio::time::timeout(LEASE, wire::read(&mut reader_half)).await;
            let (sent, stop) = match outcome {
                Ok(Ok(message)) => (inbound_tx.send(Ok(message)).await, false),
                Ok(Err(reason)) => (inbound_tx.send(Err(reason)).await, true),
                Err(_) => (inbound_tx.send(Err("timeout")).await, true),
            };
            if sent.is_err() || stop {
                break;
            }
        }
    });
    let mut writer = tokio::spawn(async move {
        loop {
            let message = tokio::select! {
                biased;
                Some(message) = control_rx.recv() => message,
                Some(message) = dispatch_rx.recv() => message,
                else => return Err("disconnected"),
            };
            tokio::time::timeout(LEASE, wire::write(&mut writer_half, &message))
                .await
                .map_err(|_| "write_timeout")??;
        }
    });
    let result: Result<()> = async {
        debug_assert_eq!(MAX_INFLIGHT, 1);
        let mut pending = pending;
        let mut server_seq = server_seq;
        let mut result_seq = lease.with_online(|online| online.result_seq).unwrap_or(0);
        let mut expires = Instant::now() + LEASE;
        if pending.is_none() {
            pump_and_send(
                &dispatch,
                &lease,
                &session,
                &conn,
                &mut pending,
                &mut server_seq,
                &dispatch_tx,
                &metrics,
            )
            .await?;
        }
        loop {
            tokio::select! {
                biased;
                _ = stop.notified() => return Err("session_replaced"),
                joined = &mut writer => {
                    return match joined {
                        Ok(Err(reason)) => Err(reason),
                        Ok(Ok(())) => Err("disconnected"),
                        Err(_) => Err("writer_failed"),
                    };
                }
                frame = inbound_rx.recv() => {
                    let Some(frame) = frame else {
                        return Err("disconnected");
                    };
                    let message = match frame {
                        Ok(frame) => frame,
                        Err(reason) => return Err(reason),
                    };
                    match message {
                        Message::Heartbeat {
                            session: got_session,
                            conn: got_conn,
                            seq,
                            execution,
                            transfer,
                        } => {
                            if got_session != session || got_conn != conn {
                                queue_rejection(&control_tx, Rejection::InvalidHeartbeat).await;
                                return Err("invalid_heartbeat");
                            }
                            let next = Instant::now() + LEASE;
                            if lease.renew(seq, next).is_err() {
                                queue_rejection(&control_tx, Rejection::InvalidHeartbeat).await;
                                return Err("invalid_heartbeat");
                            }
                            expires = next;
                            metrics.heartbeat();
                            let mut value = execution.unwrap_or_else(|| serde_json::json!({}));
                            if let Some(sample) = transfer {
                                value["transfer"] = serde_json::json!(sample);
                            }
                            let updated = lease.with_online(|online| {
                                online.seq = seq;
                                if !value.as_object().is_some_and(|object| object.is_empty()) {
                                    online.execution = Some(value.clone());
                                }
                            });
                            if updated.is_none() {
                                return Err("expired");
                            }
                            lease.record_heartbeat(seq, Some(&value));
                            if queue_control(
                                &control_tx,
                                Message::HeartbeatAck {
                                    session: session.clone(),
                                    conn: conn.clone(),
                                    seq,
                                    server_seq,
                                },
                            )
                            .is_err()
                            {
                                metrics.backpressure();
                                return Err("backpressure");
                            }
                        }
                        Message::Result {
                            session: got_session,
                            conn: got_conn,
                            seq,
                            instruction_id,
                            receipts,
                            execution,
                            received_at_ns,
                            applied_at_ns,
                        } => {
                            if got_session != session || got_conn != conn {
                                queue_rejection(&control_tx, Rejection::InvalidMessage).await;
                                return Err("invalid_message");
                            }
                            let next = Instant::now() + LEASE;
                            lease.touch(next).map_err(|_| "expired")?;
                            expires = next;
                            if seq != result_seq.saturating_add(1) {
                                queue_rejection(&control_tx, Rejection::InvalidMessage).await;
                                return Err("out_of_order_result");
                            }
                            result_seq = seq;
                            metrics.result();
                            let state = lease
                                .with_online(|online| {
                                    online.result_seq = seq;
                                    online.acked_instruction.clone()
                                })
                                .ok_or("expired")?;
                            if let Some(current) = pending.clone()
                                && current.instruction_id == instruction_id
                            {
                                if !matches_batch(&current.orders, &receipts) {
                                    queue_rejection(&control_tx, Rejection::InvalidMessage).await;
                                    return Err("invalid_receipts");
                                }
                                let observed_at = unix_ns();
                                if let (Some(received_at), Some(applied_at)) =
                                    (received_at_ns, applied_at_ns)
                                {
                                    metrics.record_latency(
                                        current.sent_at_ns,
                                        received_at,
                                        applied_at,
                                        observed_at,
                                    );
                                }
                                pending = None;
                                let updated = lease.with_online(|online| {
                                    online.pending = None;
                                    online.acked_instruction = Some(instruction_id.clone());
                                    if let Some(execution) = execution.clone() {
                                        online.execution = Some(execution);
                                    }
                                });
                                if updated.is_none() {
                                    return Err("expired");
                                }
                                lease.record_activity(execution.as_ref());
                                // Acknowledge the result before doing the
                                // scheduler round trip so a slow store does not
                                // delay the Worker's cache eviction.
                                queue_control(
                                    &control_tx,
                                    Message::ResultAck {
                                        session: session.clone(),
                                        conn: conn.clone(),
                                        instruction_id: instruction_id.clone(),
                                        server_seq,
                                    },
                                )?;
                                let scheduler = dispatch.as_ref().ok_or("dispatch_unavailable")?;
                                let orders = scheduler
                                    .poll(node_id.clone(), session.clone(), receipts)
                                    .await?;
                                if orders.is_empty() {
                                    continue;
                                }
                                if pending.is_some() {
                                    return Err("invalid_inflight");
                                }
                                server_seq = server_seq.saturating_add(1);
                                let sent_at_ns = unix_ns();
                                let instruction = Instruction {
                                    instruction_id: format!("{session}-{server_seq}"),
                                    seq: server_seq,
                                    urgent: orders.iter().any(|order| matches!(order.action, Action::Cancel)),
                                    orders,
                                    sent_at_ns,
                                };
                                pending = Some(instruction.clone());
                                lease.with_online(|online| {
                                    online.pending = Some(instruction.clone());
                                    online.server_seq = server_seq;
                                });
                                match dispatch_tx.try_send(Message::Dispatch {
                                        session: session.clone(),
                                        conn: conn.clone(),
                                        instruction,
                                    }) {
                                    Ok(()) => metrics.dispatch_sent(sent_at_ns),
                                    Err(_) => {
                                        metrics.backpressure();
                                        queue_control(&control_tx, Message::Rejected { reason: Rejection::Backpressure })?;
                                        return Err("backpressure");
                                    }
                                }
                            } else if state.as_deref() == Some(instruction_id.as_str()) {
                                // A duplicate replay of the last acknowledged
                                // result is idempotent: re-ACK without applying
                                // receipts or rerunning the scheduler.
                                queue_control(
                                    &control_tx,
                                    Message::ResultAck {
                                        session: session.clone(),
                                        conn: conn.clone(),
                                        instruction_id,
                                        server_seq,
                                    },
                                )?;
                            } else {
                                queue_rejection(&control_tx, Rejection::InvalidMessage).await;
                                return Err(if pending.is_some() {
                                    "out_of_order"
                                } else {
                                    "unknown_instruction"
                                });
                            }
                        }
                        Message::Progress {
                            session: got_session,
                            conn: got_conn,
                            allocation,
                        } => {
                            if got_session != session || got_conn != conn {
                                queue_rejection(&control_tx, Rejection::InvalidMessage).await;
                                return Err("invalid_message");
                            }
                            if !crate::config::valid_id(&allocation.run_id)
                                || allocation.generation == 0
                                || allocation.unit >= crate::dispatch::MAX_UNITS
                            {
                                queue_rejection(&control_tx, Rejection::InvalidMessage).await;
                                return Err("invalid_allocation");
                            }
                            let next = Instant::now() + LEASE;
                            lease.touch(next).map_err(|_| "expired")?;
                            expires = next;
                            metrics.progress();
                            if pending.is_none() {
                                pump_and_send(
                                    &dispatch,
                                    &lease,
                                    &session,
                                    &conn,
                                    &mut pending,
                                    &mut server_seq,
                                    &dispatch_tx,
                                    &metrics,
                                )
                                .await?;
                            }
                        }
                        _ => {
                            queue_rejection(&control_tx, Rejection::InvalidMessage).await;
                            return Err("invalid_message");
                        }
                    }
                }
                _ = wake.notified() => {
                    if pending.is_none() {
                        pump_and_send(
                            &dispatch,
                            &lease,
                            &session,
                            &conn,
                            &mut pending,
                            &mut server_seq,
                            &dispatch_tx,
                            &metrics,
                        )
                        .await?;
                    }
                }
            }
            if Instant::now() >= expires {
                return Err("expired");
            }
            if let Some(leader) = &leadership {
                leader.check()?;
            }
        }
    }
    .await;
    reader.abort();
    writer.abort();
    result
}

fn queue_control(tx: &mpsc::Sender<Message>, message: Message) -> Result<()> {
    tx.try_send(message).map_err(|_| "backpressure")
}

async fn queue_rejection(tx: &mpsc::Sender<Message>, reason: Rejection) {
    let _ = tx.try_send(Message::Rejected { reason });
    tokio::time::sleep(Duration::from_millis(10)).await;
}

#[allow(clippy::too_many_arguments)]
async fn pump_and_send(
    dispatch: &Option<Dispatch>,
    lease: &Lease,
    session: &str,
    conn: &str,
    pending: &mut Option<Instruction>,
    server_seq: &mut u64,
    dispatch_tx: &mpsc::Sender<Message>,
    metrics: &ControlMetrics,
) -> Result<()> {
    if !lease.current() {
        return Err("expired");
    }
    let Some(dispatch) = dispatch else {
        return Ok(());
    };
    let orders = dispatch.pump(lease.id.clone(), session.to_owned()).await?;
    if orders.is_empty() {
        return Ok(());
    }
    if pending.is_some() {
        return Ok(());
    }
    *server_seq = server_seq.saturating_add(1);
    let sent_at_ns = unix_ns();
    let instruction = Instruction {
        instruction_id: format!("{session}-{server_seq}"),
        seq: *server_seq,
        urgent: orders
            .iter()
            .any(|order| matches!(order.action, Action::Cancel)),
        orders,
        sent_at_ns,
    };
    *pending = Some(instruction.clone());
    if lease
        .with_online(|online| {
            online.pending = Some(instruction.clone());
            online.server_seq = *server_seq;
        })
        .is_none()
    {
        return Err("expired");
    }
    match dispatch_tx.try_send(Message::Dispatch {
        session: session.to_owned(),
        conn: conn.to_owned(),
        instruction,
    }) {
        Ok(()) => {
            metrics.dispatch_sent(sent_at_ns);
            Ok(())
        }
        Err(_) => {
            metrics.backpressure();
            Err("backpressure")
        }
    }
}

// Keep the generic writer bound available for unit-testable helpers.
#[allow(dead_code)]
async fn write_frame<W: AsyncWrite + Unpin>(writer: &mut W, message: &Message) -> Result<()> {
    wire::write(writer, message).await
}
