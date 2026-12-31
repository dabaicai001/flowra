use super::catalog::{
    self, API_VERSION, DEFAULT_LIMIT, MAX_LIMIT, MAX_REQUEST_ID_LEN, OperationSpec, RESOURCES,
    operation, resource,
};
use super::connections;
use super::controller;
use super::maintenance;
use super::plugin_catalog;
use super::plugin_import;
use super::settings::{CallerRole, Settings, TokenMaterial};
use super::store::{
    Confirmation, EventPage, EventQuery, EventRecord, NewConfirmation, OperationRecord,
    RequestIndex, Store,
};
use super::sync as sync_tasks;
use super::trace;
use super::workbench;
use crate::Role;
use crate::console::{Command, Submit};
use crate::control::{MAX_NODE_SAMPLES, NodeView};
use crate::dispatch::{
    AlgorithmRef, DEFAULT_POOL, PLUGIN, Placement, Priority, Scheduling, UnitResources,
};
use crate::plan::checkpoint::{
    MAX_CHECKPOINT_PARTICIPANTS, Participant, ParticipantKind, SnapshotUpload, checkpoint_defaults,
};
use crate::plan::{self, CompiledPlan, EngineError, PlanError, PluginResolver, ResolvedPlugin};
use crate::plugin::{Package, PluginError, RunPayload, valid_plugin_id, valid_version};
use crate::runtime::{Runtime, SYNC_WAKE_QUEUE_CAPACITY, SyncWake, plugin_summary, unix_ms};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, SyncSender, TrySendError};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};
use tokio_rustls::rustls::{ServerConnection, StreamOwned};

const MAX_FRAME_BYTES: usize = 512 * 1024;
const MAX_RESPONSE_BYTES: usize = 512 * 1024;

pub(crate) struct ServerMetrics {
    workers: usize,
    queue_capacity: usize,
    rejected_busy: AtomicU64,
    rejected_shutdown: AtomicU64,
    deadline_exceeded: AtomicU64,
    connections: AtomicU64,
    requests: AtomicU64,
    in_flight: AtomicU64,
    max_in_flight: AtomicU64,
    pub(crate) controller: Arc<controller::ControllerMetrics>,
}

impl ServerMetrics {
    fn new(settings: &Settings) -> Self {
        Self {
            workers: settings.api_workers,
            queue_capacity: settings.api_queue,
            rejected_busy: AtomicU64::new(0),
            rejected_shutdown: AtomicU64::new(0),
            deadline_exceeded: AtomicU64::new(0),
            connections: AtomicU64::new(0),
            requests: AtomicU64::new(0),
            in_flight: AtomicU64::new(0),
            max_in_flight: AtomicU64::new(0),
            controller: Arc::new(controller::ControllerMetrics::default()),
        }
    }

    fn connection_started(&self) {
        self.connections.fetch_add(1, Ordering::Relaxed);
    }

    fn request_started(&self) {
        self.requests.fetch_add(1, Ordering::Relaxed);
        let current = self.in_flight.fetch_add(1, Ordering::AcqRel) + 1;
        let mut maximum = self.max_in_flight.load(Ordering::Relaxed);
        while current > maximum {
            match self.max_in_flight.compare_exchange_weak(
                maximum,
                current,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(observed) => maximum = observed,
            }
        }
    }

    fn request_finished(&self) {
        self.in_flight.fetch_sub(1, Ordering::AcqRel);
    }

    pub(crate) fn snapshot(&self) -> Value {
        json!({
            "workers": self.workers,
            "queueCapacity": self.queue_capacity,
            "rejectedBusy": self.rejected_busy.load(Ordering::Relaxed),
            "rejectedShutdown": self.rejected_shutdown.load(Ordering::Relaxed),
            "deadlineExceeded": self.deadline_exceeded.load(Ordering::Relaxed),
            "connections": self.connections.load(Ordering::Relaxed),
            "requests": self.requests.load(Ordering::Relaxed),
            "inFlight": self.in_flight.load(Ordering::Relaxed),
            "maxObservedInFlight": self.max_in_flight.load(Ordering::Relaxed),
            "controller": self.controller.snapshot(),
        })
    }
}

struct Job {
    stream: TcpStream,
    deadline: Instant,
}

// Rustls may perform multiple socket reads/writes inside a single buffered
// operation. Enforce the same deadline below TLS and plaintext, so a small
// amount of progress never restarts the full connection timeout.
impl Job {
    fn remaining(&self) -> std::io::Result<Duration> {
        self.deadline
            .checked_duration_since(Instant::now())
            .filter(|remaining| !remaining.is_zero())
            .ok_or_else(|| std::io::ErrorKind::TimedOut.into())
    }
}

impl Read for Job {
    fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
        self.stream.set_read_timeout(Some(self.remaining()?))?;
        let count = self.stream.read(bytes)?;
        self.remaining()?;
        Ok(count)
    }
}

impl Write for Job {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.stream.set_write_timeout(Some(self.remaining()?))?;
        self.stream.write(bytes)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.remaining()?;
        self.stream.flush()
    }
}

pub(crate) struct Handle {
    shutdown: Arc<AtomicBool>,
    accept_thread: Option<JoinHandle<()>>,
    controller: Option<controller::Controller>,
    workers: Vec<JoinHandle<()>>,
    runtime: Arc<Runtime>,
    discovery: PathBuf,
    pub address: SocketAddr,
    pub metrics: Arc<ServerMetrics>,
}

impl Drop for Handle {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        uninstall_terminal_wake(&self.runtime);
        self.runtime.clear_sync_wake();
        if let Some(thread) = self.accept_thread.take() {
            let _ = thread.join();
        }
        if let Some(controller) = self.controller.take() {
            drop(controller);
        }
        for worker in self.workers.drain(..) {
            let _ = worker.join();
        }
        let _ = fs::remove_file(&self.discovery);
    }
}

pub(crate) fn start(
    runtime: Arc<Runtime>,
    settings: Settings,
    base: &Path,
    node_id: &str,
    role: Role,
    mode: flowra_security::Mode,
    shared: Option<Arc<crate::storage::SharedBackend>>,
) -> Result<Handle, String> {
    settings.validate(mode)?;
    token_entries(&settings, base)?;
    let mut worker_stores = Vec::with_capacity(settings.api_workers);
    for _ in 0..settings.api_workers {
        worker_stores.push(super::open_store(&settings, base, role, shared.clone())?);
    }
    if role == Role::Coordinator
        && let Some(store) = worker_stores.first()
    {
        // Drain state is durable in the management store; re-apply it before
        // the control plane accepts new Worker polls so a Coordinator restart
        // never silently resumes dispatch to a drained node.
        match store.maintenance_records() {
            Ok(records) => runtime.load_node_draining(
                records
                    .into_iter()
                    .filter(|(value, _)| value["state"] == "draining")
                    .filter_map(|(value, _)| value["id"].as_str().map(str::to_owned)),
            ),
            Err(_) => eprintln!(r#"{{"event":"maintenance_load_failed"}}"#),
        }
    }
    let controller_store = if role == Role::Coordinator && runtime.has_dispatch() {
        Some(super::open_store(&settings, base, role, shared.clone())?)
    } else {
        None
    };
    let listener = TcpListener::bind(settings.address)
        .map_err(|e| format!("management bind failed: {}", e.kind()))?;
    let address = listener
        .local_addr()
        .map_err(|_| "management address unavailable".to_owned())?;
    listener
        .set_nonblocking(true)
        .map_err(|_| "management listener setup failed".to_owned())?;
    let discovery = settings.discovery_path(base, node_id);
    if let Some(parent) = discovery.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent).map_err(|_| "cannot create discovery directory".to_owned())?;
    }
    let advertised = settings.advertise_address.unwrap_or(address);
    let discovery_value = json!({
        "address": advertised.to_string(),
        "nodeId": node_id,
        "role": role,
        "pid": std::process::id(),
        "startedAtMs": unix_ms(),
        "tls": settings.tls.is_some(),
        "serverName": settings.tls_server_name(),
    });
    let temporary = discovery.with_extension(format!("tmp-{}", std::process::id()));
    fs::write(&temporary, discovery_value.to_string())
        .map_err(|_| "cannot write management discovery".to_owned())?;
    fs::rename(&temporary, &discovery)
        .map_err(|_| "cannot publish management discovery".to_owned())?;

    let shutdown = Arc::new(AtomicBool::new(false));
    let metrics = Arc::new(ServerMetrics::new(&settings));
    let (job_tx, job_rx) = mpsc::sync_channel::<Job>(settings.api_queue);
    let job_rx = Arc::new(Mutex::new(job_rx));

    let mut controller_handle = None;
    if let Some(store) = controller_store {
        // The capacity-one signal channel only hints the controller; the bounded
        // dirty set inside SyncWake names the persisted records to re-read. Build
        // it first, start the controller, then publish it to API handlers and the
        // dispatch terminal-state hook (in that order).
        let (sync_wake, wake_rx) = SyncWake::new(SYNC_WAKE_QUEUE_CAPACITY);
        metrics.controller.attach_wake(sync_wake.clone());
        let handle = controller::Controller::spawn(
            runtime.clone(),
            store,
            &settings,
            sync_wake.clone(),
            wake_rx,
            metrics.controller.clone(),
        )?;
        controller_handle = Some(handle);
        if !runtime.install_sync_wake(sync_wake.clone()) {
            if let Some(controller) = controller_handle.take() {
                drop(controller);
            }
            return Err("cannot install sync controller wakeup".to_owned());
        }
        if !install_terminal_wake(&runtime) {
            runtime.clear_sync_wake();
            if let Some(controller) = controller_handle.take() {
                drop(controller);
            }
            return Err("cannot install sync terminal wakeup".to_owned());
        }
    }

    let mut workers = Vec::with_capacity(settings.api_workers);
    for (index, store) in worker_stores.into_iter().enumerate() {
        let rx = job_rx.clone();
        let worker_runtime = runtime.clone();
        let worker_settings = settings.clone();
        let worker_base = base.to_owned();
        let stop = shutdown.clone();
        let worker_metrics = metrics.clone();
        match thread::Builder::new()
            .name(format!("management-api-{index}"))
            .spawn(move || {
                api_worker(
                    rx,
                    worker_runtime,
                    store,
                    worker_settings,
                    worker_base,
                    stop,
                    worker_metrics,
                )
            }) {
            Ok(handle) => workers.push(handle),
            Err(_) => {
                shutdown.store(true, Ordering::Release);
                uninstall_terminal_wake(&runtime);
                runtime.clear_sync_wake();
                if let Some(controller) = controller_handle.take() {
                    drop(controller);
                }
                drop(job_tx);
                for worker in workers {
                    let _ = worker.join();
                }
                let _ = fs::remove_file(&discovery);
                return Err("cannot start management API worker".to_owned());
            }
        }
    }
    if role == Role::Coordinator
        && controller_handle.is_some()
        && let Some(backend) = shared
    {
        let stop = shutdown.clone();
        workers.push(
            thread::Builder::new()
                .name("storage-lifecycle".into())
                .spawn(move || {
                    let (mut offset, mut tasks) = (0, 0);
                    while !stop.load(Ordering::Acquire) {
                        if backend
                            .collect(&mut offset, crate::runtime::unix_ms())
                            .is_err()
                        {
                            eprintln!(r#"{{"event":"lifecycle_sweep_failed"}}"#);
                        }
                        if backend.prune_jobs(&mut tasks).is_err() {
                            eprintln!(r#"{{"event":"lifecycle_history_failed"}}"#);
                        }
                        if let Err(code) = super::store::archive_events(&backend) {
                            eprintln!(r#"{{"event":"audit_sweep_failed","code":"{code}"}}"#);
                        }
                        for _ in 0..10 {
                            if stop.load(Ordering::Acquire) {
                                return;
                            }
                            thread::sleep(Duration::from_millis(100));
                        }
                    }
                })
                .map_err(|_| "cannot start lifecycle worker")?,
        );
    }
    let accept_stop = shutdown.clone();
    let accept_metrics = metrics.clone();
    let tls = settings.tls.is_some();
    let timeout = Duration::from_millis(settings.request_timeout_ms);
    let accept_thread = thread::Builder::new()
        .name("management-accept".into())
        .spawn(move || accept_loop(listener, job_tx, accept_stop, tls, timeout, accept_metrics))
        .map_err(|_| "cannot start management accept thread".to_owned())?;
    Ok(Handle {
        shutdown,
        accept_thread: Some(accept_thread),
        controller: controller_handle,
        workers,
        runtime,
        discovery,
        address,
        metrics,
    })
}

/// Install the scheduler terminal-state hook. The hook receives only `sync_id`
/// hints after a terminal transaction has committed and must not block on the
/// controller or a store lock; `SyncWake` only touches its bounded dirty set and
/// the capacity-one signal channel.
fn install_terminal_wake(runtime: &Arc<Runtime>) -> bool {
    let Some(dispatch) = runtime
        .control
        .as_ref()
        .and_then(|control| control.dispatch.as_ref())
    else {
        return false;
    };
    // The hook must not hold a strong Runtime reference: the dispatch table is
    // itself owned by Runtime. A weak handle avoids a reference cycle while the
    // server handle, controller thread and callers keep Runtime alive.
    let runtime = Arc::downgrade(runtime);
    dispatch.install_terminal_wake(Arc::new(move |ids: &[String]| {
        if let Some(runtime) = runtime.upgrade() {
            runtime.wake_sync_jobs(ids);
        }
    }));
    true
}

/// Replace the terminal hook with a no-op so dropping the server releases the
/// wake handle and late scheduler commits cannot enqueue hints for a stopped
/// controller.
fn uninstall_terminal_wake(runtime: &Runtime) {
    if let Some(dispatch) = runtime
        .control
        .as_ref()
        .and_then(|control| control.dispatch.as_ref())
    {
        let noop: crate::control::TerminalHook = Arc::new(|_: &[String]| {});
        dispatch.install_terminal_wake(noop);
    }
}

struct TokenEntry {
    identity: String,
    role: CallerRole,
    tokens: Vec<String>,
}

#[derive(Clone)]
pub(super) struct Caller {
    pub(super) identity: String,
    pub(super) role: CallerRole,
    credential: Option<[u8; 32]>,
}

impl Caller {
    pub(super) fn can_read(&self, kind: &str) -> bool {
        self.readable(kind)
    }

    /// Mirrors the T04 node audit gate: administrators and unrestricted
    /// read-only identities may read audit records; designers, operators and
    /// certificate-restricted viewers may not.
    pub(super) fn can_read_audit(&self) -> bool {
        !self.restricted() && !matches!(self.role, CallerRole::Designer | CallerRole::Operator)
    }

    fn restricted(&self) -> bool {
        self.credential.is_some() && self.role == CallerRole::Viewer
    }
    fn readable(&self, kind: &str) -> bool {
        if self.restricted() {
            return matches!(kind, "node" | "security" | "algorithm" | "process");
        }
        match self.role {
            CallerRole::Designer => matches!(
                kind,
                "node"
                    | "algorithm"
                    | "plugin"
                    | "draft"
                    | "operator"
                    | "plan"
                    | "job"
                    | "connection"
            ),
            CallerRole::Operator => matches!(
                kind,
                "node" | "algorithm" | "plugin" | "sync" | "job" | "process" | "connection"
            ),
            // Connections include infrastructure metadata and credential
            // references; read-only monitoring identities cannot enumerate or
            // guess them. T14/T15 may introduce explicit per-resource grants.
            CallerRole::Viewer => kind != "connection",
            CallerRole::Admin => true,
        }
    }
    fn fingerprint(&self, operation: &str, input: &Value) -> String {
        let original = fingerprint(operation, input);
        let Some(credential) = self.credential else {
            return original;
        };
        // Keep the original idempotency key across rotations. A prior result
        // becomes a conflict, never a second execution under the same key.
        let mut hash = Sha256::new();
        hash.update(b"flowra.request.v2\0");
        hash.update(credential);
        hash.update(original.as_bytes());
        format!("{:x}", hash.finalize())
    }
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut different = 0u8;
    for (a, b) in left.iter().zip(right) {
        different |= a ^ b;
    }
    different == 0
}

fn authenticate(tokens: &[TokenEntry], token: &str, secure: bool) -> Option<Caller> {
    let bytes = token.as_bytes();
    let mut found = None;
    for entry in tokens {
        if entry
            .tokens
            .iter()
            .any(|candidate| constant_time_eq(candidate.as_bytes(), bytes))
        {
            if found.is_some() {
                return None;
            }
            found = Some(Caller {
                identity: entry.identity.clone(),
                role: entry.role,
                credential: secure.then(|| Sha256::digest(bytes).into()),
            });
        }
    }
    found
}

fn accept_loop(
    listener: TcpListener,
    sender: SyncSender<Job>,
    stop: Arc<AtomicBool>,
    tls: bool,
    timeout: Duration,
    metrics: Arc<ServerMetrics>,
) {
    while !stop.load(Ordering::Acquire) {
        match listener.accept() {
            Ok((stream, _peer)) => {
                let deadline = Instant::now() + timeout;
                let _ = stream.set_nodelay(true);
                match sender.try_send(Job { stream, deadline }) {
                    Ok(()) => {}
                    Err(TrySendError::Full(job)) => {
                        metrics.rejected_busy.fetch_add(1, Ordering::Relaxed);
                        // Plaintext development clients get an explicit,
                        // bounded backpressure response. TLS clients see the
                        // connection close rather than a plaintext downgrade.
                        if !tls {
                            let mut stream = job.stream;
                            if stream.set_nonblocking(true).is_err() {
                                continue;
                            }
                            let response = error_response(
                                "busy",
                                &ApiError::failed("server_busy")
                                    .retryable(true)
                                    .message("管理 API 并发已满，请稍后重试。"),
                                None,
                            );
                            let _ = write_response(&mut stream, &response);
                            let _ = stream.shutdown(Shutdown::Write);
                            // Consume bytes already sent by the rejected client
                            // before closing, otherwise the kernel can discard
                            // the explicit backpressure response with an RST.
                            let mut drain = [0u8; 8192];
                            // Never wait for future bytes or keep draining a
                            // continuously writable peer on the accept thread.
                            for _ in 0..MAX_FRAME_BYTES.div_ceil(drain.len()) {
                                match stream.read(&mut drain) {
                                    Ok(0) | Err(_) => break,
                                    Ok(_) => continue,
                                }
                            }
                        }
                    }
                    Err(TrySendError::Disconnected(_)) => break,
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(5));
            }
            Err(_) => thread::sleep(Duration::from_millis(20)),
        }
    }
}

fn api_worker(
    receiver: Arc<Mutex<mpsc::Receiver<Job>>>,
    runtime: Arc<Runtime>,
    mut store: Store,
    settings: Settings,
    base: PathBuf,
    stop: Arc<AtomicBool>,
    metrics: Arc<ServerMetrics>,
) {
    loop {
        if stop.load(Ordering::Acquire) {
            break;
        }
        let job = {
            let receiver = receiver.lock().unwrap_or_else(|e| e.into_inner());
            match receiver.recv_timeout(Duration::from_millis(50)) {
                Ok(job) => Some(job),
                Err(mpsc::RecvTimeoutError::Timeout) => None,
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }
        };
        let Some(job) = job else {
            continue;
        };
        if stop.load(Ordering::Acquire) {
            metrics.rejected_shutdown.fetch_add(1, Ordering::Relaxed);
            continue;
        }
        metrics.connection_started();
        let deadline = job.deadline;
        if Instant::now() < deadline {
            let _ = handle_stream(job, &runtime, &mut store, &settings, &base, &metrics);
        }
        if Instant::now() >= deadline {
            metrics.deadline_exceeded.fetch_add(1, Ordering::Relaxed);
        }
    }
}

fn handle_stream(
    mut stream: Job,
    runtime: &Runtime,
    store: &mut Store,
    settings: &Settings,
    base: &Path,
    metrics: &ServerMetrics,
) -> Result<(), ()> {
    stream.stream.set_nonblocking(false).map_err(|_| ())?;
    let deadline = stream.deadline;
    if let Some(tls) = &settings.tls {
        match crate::transport::server_config(
            &base.join(&tls.certificate),
            &base.join(&tls.key),
            None,
        ) {
            Ok(config) => match ServerConnection::new(Arc::new(config)) {
                Ok(connection) => {
                    let mut encrypted = StreamOwned::new(connection, stream);
                    let result = handle_connection(
                        &mut encrypted,
                        runtime,
                        store,
                        settings,
                        base,
                        metrics,
                        deadline,
                    );
                    encrypted.conn.send_close_notify();
                    let _ = encrypted.flush();
                    result
                }
                Err(_) => Err(()),
            },
            Err(_) => Err(()),
        }
    } else {
        handle_connection(
            &mut stream,
            runtime,
            store,
            settings,
            base,
            metrics,
            deadline,
        )
    }
}

trait Connection: Read + Write {}
impl<T: Read + Write> Connection for T {}

fn entry(identity: String, material: TokenMaterial) -> TokenEntry {
    let mut tokens = vec![material.current];
    if let Some(previous) = material.previous {
        tokens.push(previous);
    }
    TokenEntry {
        identity,
        role: material.role,
        tokens,
    }
}

fn token_entries(settings: &Settings, base: &Path) -> Result<Vec<TokenEntry>, String> {
    Ok(settings
        .load_token_materials(base)?
        .into_iter()
        .map(|(identity, material)| entry(identity, material))
        .collect())
}

fn handle_connection(
    stream: &mut dyn Connection,
    runtime: &Runtime,
    store: &mut Store,
    settings: &Settings,
    base: &Path,
    metrics: &ServerMetrics,
    deadline: Instant,
) -> Result<(), ()> {
    let read = {
        let mut reader = BufReader::new(&mut *stream);
        read_bounded_line(&mut reader, MAX_FRAME_BYTES)
    };
    let line = match read {
        Ok(Some(line)) => line,
        Ok(None) => return Ok(()),
        Err(LineError::TooLong) => {
            let _ = write_response(
                stream,
                &error_response("invalid", &ApiError::invalid("frame_too_large"), None),
            );
            return Ok(());
        }
        Err(LineError::Io) => return Err(()),
    };
    if line.is_empty() || Instant::now() >= deadline {
        return Ok(());
    }
    metrics.request_started();
    // A TLS connection opened before revocation must not retain old tokens.
    let tokens = token_entries(settings, base).unwrap_or_default();
    let handled = handle_line(&line, runtime, store, settings, &tokens, metrics, base);
    metrics.request_finished();
    // handle_line always returns a response and the post-action to perform
    // only after that response is flushed.
    let (response, post) = handled;
    write_response(stream, &response).map_err(|_| ())?;
    if post == Some(PostAction::Shutdown) && runtime.request_shutdown() {
        // The main loop logs the stop event and drops the management handle.
    }
    Ok(())
}

enum LineError {
    TooLong,
    Io,
}

fn read_bounded_line(reader: &mut impl BufRead, max: usize) -> Result<Option<Vec<u8>>, LineError> {
    let mut output = Vec::new();
    loop {
        let buffer = reader.fill_buf().map_err(|_| LineError::Io)?;
        if buffer.is_empty() {
            return Ok(if output.is_empty() {
                None
            } else {
                Some(output)
            });
        }
        if let Some(position) = buffer.iter().position(|byte| *byte == b'\n') {
            let take = position + 1;
            if output.len().saturating_add(take) > max {
                return Err(LineError::TooLong);
            }
            output.extend_from_slice(&buffer[..take]);
            reader.consume(take);
            return Ok(Some(output));
        }
        if output.len().saturating_add(buffer.len()) > max {
            return Err(LineError::TooLong);
        }
        let length = buffer.len();
        output.extend_from_slice(buffer);
        reader.consume(length);
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PostAction {
    Shutdown,
}

fn write_response(stream: &mut dyn Write, response: &Value) -> std::io::Result<()> {
    let mut bytes = serde_json::to_vec(response).map_err(std::io::Error::other)?;
    if bytes.len() > MAX_RESPONSE_BYTES {
        bytes = serde_json::to_vec(&error_response(
            "invalid",
            &ApiError::invalid("response_too_large"),
            None,
        ))
        .unwrap_or_default();
    }
    stream.write_all(&bytes)?;
    stream.write_all(b"\n")?;
    stream.flush()
}

fn handle_line(
    line: &[u8],
    runtime: &Runtime,
    store: &mut Store,
    settings: &Settings,
    tokens: &[TokenEntry],
    metrics: &ServerMetrics,
    base: &Path,
) -> (Value, Option<PostAction>) {
    let parsed: Result<Envelope, _> = serde_json::from_slice(line);
    let envelope = match parsed {
        Ok(envelope) => envelope,
        Err(_) => {
            let response = error_response("invalid", &ApiError::invalid("invalid_request"), None);
            let audit = Audit {
                operation: "invalid".into(),
                request_id: None,
                resource_type: None,
                resource_id: None,
                outcome: "error",
                detail: Some("invalid_request".into()),
                dry_run: false,
            };
            if store
                .record_event(&event_from(runtime, "anonymous", &audit))
                .is_err()
            {
                eprintln!(r#"{{"event":"audit_result_unconfirmed"}}"#);
            }
            return (response, None);
        }
    };
    let correlation = if valid_request_id(&envelope.request_id) {
        envelope.request_id.clone()
    } else {
        "invalid".to_owned()
    };
    if envelope.api_version != API_VERSION {
        let response = error_response(
            &correlation,
            &ApiError::invalid("unsupported_api_version"),
            None,
        );
        record_simple_audit(
            store,
            runtime,
            "anonymous",
            "envelope",
            &correlation,
            None,
            "error",
            Some("unsupported_api_version"),
            false,
        );
        return (response, None);
    }
    if !valid_request_id(&envelope.request_id) {
        let response = error_response(&correlation, &ApiError::invalid("invalid_request_id"), None);
        // Never persist the caller-supplied invalid value. Record only the
        // fixed operation name and correlation placeholder so malformed
        // authenticated or anonymous attempts remain visible in the audit.
        record_simple_audit(
            store,
            runtime,
            "anonymous",
            "envelope",
            &correlation,
            None,
            "error",
            Some("invalid_request_id"),
            false,
        );
        return (response, None);
    }
    let Some(caller) = authenticate(tokens, &envelope.token, settings.tls.is_some()) else {
        let response = error_response(&correlation, &ApiError::denied("unauthorized"), None);
        record_simple_audit(
            store,
            runtime,
            "anonymous",
            &envelope.kind,
            &correlation,
            None,
            "denied",
            Some("unauthorized"),
            false,
        );
        return (response, None);
    };
    let operation = if envelope.kind == "invoke" {
        envelope.params["operation"].as_str().unwrap_or("invoke")
    } else {
        &envelope.kind
    };
    // For a resource read, carry only the sanitized, caller-supplied target
    // hint. It is used only by the early restricted-reader denial below; the
    // normal handlers build their own audit records after parsing params.
    let pending_resource_type =
        matches!(envelope.kind.as_str(), "resources.list" | "resources.get")
            .then(|| {
                envelope.params["resourceType"]
                    .as_str()
                    .map(sanitize_label)
                    .filter(|value| !value.is_empty())
            })
            .flatten();
    let pending_resource_id = (envelope.kind == "resources.get")
        .then(|| {
            envelope.params["id"]
                .as_str()
                .map(sanitize_label)
                .filter(|value| !value.is_empty())
        })
        .flatten();
    let pending = Audit {
        operation: sanitize_label(operation),
        request_id: Some(correlation.clone()),
        resource_type: pending_resource_type,
        resource_id: pending_resource_id,
        outcome: "error",
        detail: None,
        dry_run: envelope.params["dryRun"].as_bool().unwrap_or(false),
    };
    if let Err(code) = store.reserve_audit(event_from(runtime, &caller.identity, &pending)) {
        eprintln!(r#"{{"event":"audit_reservation_failed"}}"#);
        return (
            error_response(&correlation, &ApiError::failed(code), None),
            None,
        );
    }
    let outcome = match envelope.kind.as_str() {
        "resources.list" | "resources.get" | "events.list" | "operations.status"
            if (if matches!(envelope.kind.as_str(), "resources.list" | "resources.get") {
                !caller.readable(envelope.params["resourceType"].as_str().unwrap_or_default())
            } else {
                caller.restricted()
                    || matches!(caller.role, CallerRole::Designer | CallerRole::Operator)
            }) =>
        {
            simple_outcome(
                error_response(&correlation, &ApiError::denied("permission_denied"), None),
                Audit {
                    outcome: "denied",
                    detail: Some("permission_denied".into()),
                    ..pending
                },
            )
        }
        "capabilities" => {
            handle_capabilities(runtime, &caller, &correlation, &envelope.params, metrics)
        }
        "resources.list" => handle_resources_list(
            runtime,
            store,
            &caller,
            &correlation,
            &envelope.params,
            settings,
        ),
        "resources.get" => handle_resources_get(
            runtime,
            store,
            &caller,
            &correlation,
            &envelope.params,
            settings,
        ),
        "events.list" => {
            handle_events_list(runtime, store, &caller, &correlation, &envelope.params)
        }
        "operations.status" => {
            handle_operations_status(runtime, store, &caller, &correlation, &envelope.params)
        }
        "invoke" => {
            return handle_invoke_request(
                runtime,
                store,
                settings,
                &caller,
                &correlation,
                &envelope.params,
                metrics,
                base,
            );
        }
        _ => simple_outcome(
            error_response(&correlation, &ApiError::invalid("unknown_api_kind"), None),
            Audit {
                operation: sanitize_label(&envelope.kind),
                request_id: Some(correlation.clone()),
                resource_type: None,
                resource_id: None,
                outcome: "error",
                detail: Some("unknown_api_kind".into()),
                dry_run: false,
            },
        ),
    };
    let SimpleOutcome {
        response,
        mut audit,
        post,
    } = outcome;
    audit.request_id = Some(correlation.clone());
    if audit.request_id.as_deref() == Some("") {
        audit.request_id = None;
    }
    if store
        .record_event(&event_from(runtime, &caller.identity, &audit))
        .is_err()
    {
        eprintln!(r#"{{"event":"audit_result_unconfirmed"}}"#);
    }
    (response, post)
}

fn event_from(_runtime: &Runtime, identity: &str, audit: &Audit) -> EventRecord {
    EventRecord {
        timestamp_ms: unix_ms(),
        identity: identity.to_owned(),
        operation: audit.operation.clone(),
        request_id: audit.request_id.clone().map(|id| sanitize_label(&id)),
        resource_type: audit.resource_type.clone(),
        resource_id: audit.resource_id.clone(),
        outcome: audit.outcome.to_owned(),
        detail: audit.detail.clone(),
        dry_run: audit.dry_run,
    }
}

#[allow(clippy::too_many_arguments)]
fn record_simple_audit(
    store: &mut Store,
    runtime: &Runtime,
    identity: &str,
    operation: &str,
    request_id: &str,
    resource: Option<(&str, &str)>,
    outcome: &'static str,
    detail: Option<&str>,
    dry_run: bool,
) {
    let audit = Audit {
        operation: sanitize_label(operation),
        request_id: Some(request_id.to_owned()),
        resource_type: resource.map(|(kind, _)| kind.to_owned()),
        resource_id: resource.map(|(_, id)| id.to_owned()),
        outcome,
        detail: detail.map(str::to_owned),
        dry_run,
    };
    if store
        .record_event(&event_from(runtime, identity, &audit))
        .is_err()
    {
        eprintln!(r#"{{"event":"audit_result_unconfirmed"}}"#);
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Envelope {
    api_version: String,
    request_id: String,
    token: String,
    kind: String,
    #[serde(default = "empty_object")]
    params: Value,
}

fn empty_object() -> Value {
    Value::Object(Map::new())
}

fn valid_request_id(id: &str) -> bool {
    (1..=MAX_REQUEST_ID_LEN).contains(&id.len())
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-' | b':'))
}

fn sanitize_label(value: &str) -> String {
    value
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-' | ':'))
        .take(128)
        .collect()
}

#[derive(Clone)]
struct Audit {
    operation: String,
    request_id: Option<String>,
    resource_type: Option<String>,
    resource_id: Option<String>,
    outcome: &'static str,
    detail: Option<String>,
    dry_run: bool,
}

struct SimpleOutcome {
    response: Value,
    audit: Audit,
    post: Option<PostAction>,
}

fn simple_outcome(response: Value, audit: Audit) -> SimpleOutcome {
    SimpleOutcome {
        response,
        audit,
        post: None,
    }
}

#[derive(Debug)]
pub(super) struct ApiError {
    pub(super) code: String,
    pub(super) kind: &'static str,
    pub(super) message: Option<String>,
    pub(super) path: Option<String>,
    pub(super) retryable: Option<bool>,
    /// Boxed so adding structured reference details does not enlarge every
    /// `Result<_, ApiError>` in the management layer past clippy's threshold.
    pub(super) details: Option<Box<Value>>,
}

impl ApiError {
    pub(super) fn new(code: impl Into<String>, kind: &'static str) -> Self {
        Self {
            code: code.into(),
            kind,
            message: None,
            path: None,
            retryable: None,
            details: None,
        }
    }

    pub(super) fn invalid(code: impl Into<String>) -> Self {
        Self::new(code, "invalid")
    }

    pub(super) fn denied(code: impl Into<String>) -> Self {
        Self::new(code, "access_denied")
    }

    pub(super) fn unavailable(code: impl Into<String>) -> Self {
        Self::new(code, "unavailable").retryable(true)
    }

    pub(super) fn conflict(code: impl Into<String>) -> Self {
        Self::new(code, "conflict")
    }

    pub(super) fn failed(code: impl Into<String>) -> Self {
        Self::new(code, "failed")
    }

    pub(super) fn retryable(mut self, value: bool) -> Self {
        self.retryable = Some(value);
        self
    }

    pub(super) fn message(mut self, message: impl Into<String>) -> Self {
        self.message = Some(message.into());
        self
    }

    pub(super) fn path(mut self, path: impl Into<String>) -> Self {
        self.path = Some(path.into());
        self
    }

    pub(super) fn details(mut self, details: Value) -> Self {
        self.details = Some(Box::new(details));
        self
    }

    fn to_value(&self) -> Value {
        let retryable = self.retryable.unwrap_or(self.kind == "unavailable");
        let mut value = json!({
            "code": self.code,
            "kind": self.kind,
            "retryable": retryable,
        });
        if let Some(message) = &self.message {
            value["message"] = json!(message);
        }
        if let Some(path) = &self.path {
            value["path"] = json!(path);
        }
        if let Some(details) = &self.details {
            value["details"] = (**details).clone();
        }
        value
    }

    pub(super) fn from_plugin(error: PluginError) -> Self {
        let kind = match error.code.as_str() {
            "plugins_unavailable" | "catalog_busy" | "upload_store_failed" => "unavailable",
            "version_conflict"
            | "upload_chunk_conflict"
            | "upload_already_committed"
            | "upload_incomplete"
            | "preview_mismatch" => "conflict",
            "plugin_not_found"
            | "plugin_disabled"
            | "plugin_uninstalled"
            | "version_not_active"
            | "invalid_version_direction"
            | "upload_not_found"
            | "upload_expired"
            | "upload_corrupt"
            | "upload_state_corrupt"
            | "artifact_mismatch"
            | "missing_artifact"
            | "artifact_digest_mismatch" => "failed",
            "invalid_manifest"
            | "invalid_schema"
            | "invalid_plugin_id"
            | "invalid_name"
            | "invalid_category"
            | "invalid_description"
            | "invalid_version"
            | "invalid_plugin_type"
            | "unsupported_plugin_type"
            | "unsupported_sdk_version"
            | "unsupported_permission"
            | "invalid_permissions"
            | "invalid_output_level"
            | "invalid_batch_handle"
            | "invalid_schema_policy"
            | "invalid_field_key"
            | "duplicate_field_key"
            | "invalid_field_label"
            | "unsupported_field_component"
            | "secret_default_forbidden"
            | "invalid_field_default"
            | "invalid_config"
            | "unknown_field"
            | "required_field"
            | "invalid_type"
            | "unknown_column"
            | "invalid_column"
            | "credential_unavailable"
            | "invalid_input"
            | "invalid_record"
            | "unsupported_operation"
            | "request_too_large"
            | "payload_too_large"
            | "invalid_payload"
            | "payload_not_found"
            | "missing_manifest"
            | "missing_schema"
            | "package_not_found"
            | "invalid_package"
            | "invalid_artifact"
            | "import_denied"
            | "missing_export"
            | "invalid_export"
            | "invalid_dependencies"
            | "unsupported_package_format"
            | "unexpected_package_entry"
            | "untrusted_package"
            | "invalid_upload_id"
            | "invalid_chunk_index"
            | "invalid_chunk_size"
            | "invalid_chunk_encoding"
            | "chunk_size_too_small"
            | "too_many_uploads"
            | "upload_quota_exceeded"
            | "upload_chunk_digest_mismatch"
            | "upload_digest_mismatch"
            | "upload_size_mismatch"
            | "invalid_sha256"
            | "invalid_preview_digest"
            | "invalid_direction"
            | "invalid_field" => "invalid",
            _ => "failed",
        };
        let mut result = Self::new(error.code, kind);
        result.message = error.message;
        result.path = error.path;
        result
    }
}

fn error_response(request_id: &str, error: &ApiError, execution_id: Option<&str>) -> Value {
    let mut response = json!({
        "apiVersion": API_VERSION,
        "requestId": request_id,
        "ok": false,
        "error": error.to_value(),
    });
    if let Some(execution_id) = execution_id {
        response["executionId"] = json!(execution_id);
    }
    response
}

fn success_response(
    request_id: &str,
    result: Value,
    execution_id: Option<&str>,
    replayed: bool,
) -> Value {
    let mut response = json!({
        "apiVersion": API_VERSION,
        "requestId": request_id,
        "ok": true,
        "result": result,
    });
    if let Some(execution_id) = execution_id {
        response["executionId"] = json!(execution_id);
    }
    if replayed {
        response["replayed"] = json!(true);
    }
    response
}

// ---------------------------------------------------------------------------
// Discovery, resources and events
// ---------------------------------------------------------------------------

fn unavailable_reason(
    runtime: &Runtime,
    caller: &Caller,
    spec: &OperationSpec,
) -> Option<&'static str> {
    // T11: offline import sessions (including the read-only status/preview
    // helpers) are an administrator-only capability. A viewer cannot probe
    // staged upload ids, preview packages or manage imported versions.
    if spec.id.starts_with("plugins.import.") && caller.role != CallerRole::Admin {
        return Some("permission_denied");
    }
    if (spec.mutating && !caller.role.permits_write(spec.id))
        || (!spec.mutating
            && match caller.role {
                CallerRole::Designer => !matches!(
                    spec.id,
                    "jobs.preview"
                        | "jobs.validate"
                        | "runs.status"
                        | "plans.validate"
                        | "plans.diagnose"
                        | "plans.shards"
                        | "jobs.queue"
                        | "plugins.catalog"
                        | "workbench.overview"
                        | "alerts.list"
                ),
                CallerRole::Operator => !matches!(
                    spec.id,
                    "jobs.queue"
                        | "jobs.validate"
                        | "runs.status"
                        | "process.health"
                        | "process.observe"
                        | "syncs.diagnose"
                        | "plugins.catalog"
                        | "workbench.overview"
                        | "alerts.list"
                ),
                _ => false,
            })
        || (caller.restricted()
            && !matches!(
                spec.id,
                "process.observe"
                    | "process.health"
                    | "security.status"
                    | "workbench.overview"
                    | "alerts.list"
            ))
    {
        return Some("permission_denied");
    }
    match spec.id {
        "jobs.queue" | "jobs.validate" | "jobs.submit" | "jobs.cancel" | "jobs.preview"
        | "runs.status" => {
            if runtime.role != Role::Coordinator {
                Some("coordinator_only")
            } else if matches!(
                spec.id,
                "jobs.queue" | "jobs.cancel" | "jobs.preview" | "runs.status"
            ) && !runtime.has_dispatch()
            {
                Some("dispatch_unavailable")
            } else {
                None
            }
        }
        "plugins.install"
        | "plugins.enable"
        | "plugins.disable"
        | "plugins.uninstall"
        | "plugins.switch"
        | "plugins.import.begin"
        | "plugins.import.chunk"
        | "plugins.import.status"
        | "plugins.import.preview"
        | "plugins.import.commit"
        | "plugins.import.abort" => {
            if runtime.role != Role::Coordinator {
                Some("coordinator_only")
            } else if !runtime.has_plugins() {
                Some("plugins_unavailable")
            } else {
                None
            }
        }
        "process.reload" => {
            if runtime.role != Role::Worker {
                Some("coordinator_only")
            } else if runtime.control.is_none() {
                Some("control_unavailable")
            } else {
                None
            }
        }
        "drafts.save" | "drafts.delete" | "plans.validate" | "plans.diagnose" | "plans.publish"
        | "plans.shards" => {
            if runtime.role != Role::Coordinator {
                Some("coordinator_only")
            } else {
                None
            }
        }
        "checkpoints.open"
        | "checkpoints.start"
        | "checkpoints.snapshot"
        | "checkpoints.prepare"
        | "checkpoints.resolve"
        | "checkpoints.recover"
        | "checkpoints.migrate"
        | "checkpoints.ackOutput" => {
            if runtime.role != Role::Coordinator {
                Some("coordinator_only")
            } else {
                None
            }
        }
        "syncs.save" | "syncs.diagnose" => {
            if runtime.role != Role::Coordinator {
                Some("coordinator_only")
            } else {
                None
            }
        }
        "syncs.test" | "syncs.start" | "syncs.pause" | "syncs.resume" | "syncs.calibrate"
        | "syncs.stop" | "syncs.delete" | "syncs.takeover" => {
            if runtime.role != Role::Coordinator {
                Some("coordinator_only")
            } else if !runtime.has_dispatch() {
                Some("dispatch_unavailable")
            } else {
                None
            }
        }
        "connections.save" | "connections.rotate" | "connections.delete" => {
            if runtime.role != Role::Coordinator {
                Some("coordinator_only")
            } else {
                None
            }
        }
        "connections.test" => {
            if runtime.role != Role::Coordinator {
                Some("coordinator_only")
            } else if !runtime.has_dispatch() {
                Some("dispatch_unavailable")
            } else {
                None
            }
        }
        "nodes.drain" | "nodes.resume" => {
            if runtime.role != Role::Coordinator {
                Some("coordinator_only")
            } else if !runtime.has_dispatch() {
                Some("dispatch_unavailable")
            } else if runtime.control.is_none() {
                Some("control_unavailable")
            } else {
                None
            }
        }
        "workbench.overview" | "alerts.list" => {
            if runtime.role != Role::Coordinator {
                Some("coordinator_only")
            } else {
                None
            }
        }
        _ => None,
    }
}

fn plan_failure(error: PlanError) -> ApiError {
    let mut api = match error.code.as_str() {
        "plugin_not_found" | "plugin_disabled" | "draft_not_found" | "management_store_error" => {
            ApiError::failed(error.code.clone())
        }
        _ => ApiError::invalid(error.code.clone()),
    };
    api = api.path(error.path).message(error.message);
    api
}

fn checkpoint_failure(error: EngineError) -> ApiError {
    let kind = match error.code {
        "stale_generation"
        | "generation_mismatch"
        | "run_conflict"
        | "sync_checkpoint_managed"
        | "checkpoint_in_progress"
        | "outputs_pending"
        | "checkpoint_incomplete"
        | "checkpoint_closed"
        | "checkpoint_aborted"
        | "snapshot_conflict"
        | "prepare_conflict"
        | "snapshot_not_uploaded"
        | "handle_not_committable"
        | "migration_blocked"
        | "savepoint_mismatch" => "conflict",
        "run_not_found"
        | "checkpoint_not_found"
        | "handle_not_found"
        | "snapshot_not_found"
        | "snapshot_missing"
        | "snapshot_corrupt"
        | "storage_error"
        | "randomness_unavailable"
        | "generation_exhausted" => "failed",
        _ => "invalid",
    };
    let mut api = ApiError::new(error.code, kind).message(error.message);
    if matches!(error.code, "storage_error" | "randomness_unavailable") {
        api = api.retryable(true);
    }
    api
}

/// Resolve plugin metadata for plan compilation from the installed catalogue.
/// This only reads manifests and digests; plugin code is never executed.
struct RuntimePlugins<'a>(&'a Runtime);

impl PluginResolver for RuntimePlugins<'_> {
    fn resolve(&self, id: &str, version: &str) -> Result<ResolvedPlugin, PlanError> {
        let (_, record) = self.0.plugin_record(id, version).map_err(|error| {
            PlanError::new(
                error.code,
                "",
                error
                    .message
                    .unwrap_or_else(|| "plugin catalogue lookup failed".to_owned()),
            )
        })?;
        let Some(record) = record else {
            return Err(PlanError::new(
                "plugin_not_found",
                "",
                format!("plugin {id}@{version} is not installed"),
            ));
        };
        if !record.enabled {
            return Err(PlanError::new(
                "plugin_disabled",
                "",
                format!(
                    "plugin {id}@{version} is disabled; enable that version before publishing a plan that uses it"
                ),
            ));
        }
        Ok(ResolvedPlugin {
            digest: record.artifact.digest.clone(),
            kind: record.manifest.kind,
            form: record.form.clone(),
        })
    }
}

fn compile_plan_request(
    runtime: &Runtime,
    store: &Store,
    input: &Value,
) -> Result<(plan::PlanSpec, CompiledPlan), ApiError> {
    let draft_loader = |draft_id: &str| -> Result<Option<Value>, PlanError> {
        store.draft(draft_id).map_err(|_| {
            PlanError::new(
                "management_store_error",
                "/draftId",
                "cannot read the stored draft",
            )
        })
    };
    plan::compile_request(input, &draft_loader, &RuntimePlugins(runtime)).map_err(plan_failure)
}

fn plan_summary(value: &Value) -> Value {
    json!({
        "planId": value["planId"],
        "taskId": value["taskId"],
        "version": value["version"],
        "name": value["name"],
        "digest": value["digest"],
        "stateIdentity": value["stateIdentity"],
        "stateSchemaVersion": value["stateSchemaVersion"],
        "sharding": value["sharding"],
        "nodeCount": value["nodes"].as_array().map_or(0, Vec::len),
        "publishedAtMs": value["publishedAtMs"],
        "publishedBy": value["publishedBy"],
    })
}

fn handle_capabilities(
    runtime: &Runtime,
    caller: &Caller,
    request_id: &str,
    params: &Value,
    metrics: &ServerMetrics,
) -> SimpleOutcome {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct Params {
        #[serde(default)]
        operation_id: Option<String>,
    }
    let params: Params = match serde_json::from_value(params.clone()) {
        Ok(params) => params,
        Err(_) => {
            return simple_outcome(
                error_response(request_id, &ApiError::invalid("invalid_params"), None),
                Audit {
                    operation: "capabilities".into(),
                    request_id: Some(request_id.into()),
                    resource_type: None,
                    resource_id: None,
                    outcome: "error",
                    detail: Some("invalid_params".into()),
                    dry_run: false,
                },
            );
        }
    };
    let describe = |spec: &OperationSpec| -> Value {
        let reason = unavailable_reason(runtime, caller, spec);
        json!({
            "id": spec.id,
            "title": spec.title,
            "description": spec.description,
            "mutating": spec.mutating,
            "confirmationRequired": spec.confirmation_required,
            "dryRun": spec.dry_run,
            "available": reason.is_none(),
            "unavailableReason": reason,
            "inputSchema": (spec.input)(),
            "outputSchema": (spec.output)(),
        })
    };
    if let Some(operation_id) = &params.operation_id {
        let Some(spec) = operation(operation_id) else {
            return simple_outcome(
                error_response(request_id, &ApiError::invalid("unknown_operation"), None),
                Audit {
                    operation: "capabilities.describe".into(),
                    request_id: Some(request_id.into()),
                    resource_type: Some("operation".into()),
                    resource_id: Some(sanitize_label(operation_id)),
                    outcome: "error",
                    detail: Some("unknown_operation".into()),
                    dry_run: false,
                },
            );
        };
        let result = json!({
            "apiVersion": API_VERSION,
            "catalogVersion": 1,
            "caller": {"identity": caller.identity, "role": caller.role.as_str()},
            "operation": describe(spec),
            "algorithms": catalog::algorithm_values(),
            "streamOperators": plan::builtin_operator_values(),
            "planningDefaults": plan::planning_defaults(),
            "checkpointDefaults": checkpoint_defaults(),
            "limits": limits(),
        });
        return simple_outcome(
            success_response(request_id, result, None, false),
            Audit {
                operation: "capabilities.describe".into(),
                request_id: Some(request_id.into()),
                resource_type: Some("operation".into()),
                resource_id: Some(spec.id.into()),
                outcome: "ok",
                detail: None,
                dry_run: false,
            },
        );
    }
    let operations: Vec<Value> = catalog::OPERATIONS.iter().map(describe).collect();
    let resources: Vec<Value> = RESOURCES
        .iter()
        .filter(|spec| caller.readable(spec.kind))
        .map(|spec| {
            json!({
                "type": spec.kind,
                "title": spec.title,
                "description": spec.description,
                "list": true,
                "get": true,
                "filters": spec.filters,
                "schema": (spec.schema)(),
            })
        })
        .collect();
    let result = json!({
        "apiVersion": API_VERSION,
        "catalogVersion": 1,
        "server": {
            "nodeId": runtime.node_id,
            "role": runtime.role,
            "implementation": "flowra",
            "version": env!("CARGO_PKG_VERSION"),
            "api": metrics.snapshot(),
        },
        "caller": {"identity": caller.identity, "role": caller.role.as_str()},
        "resources": resources,
        "operations": operations,
        "algorithms": catalog::algorithm_values(),
        "priorities": catalog::priority_values(),
        "schedulingDefaults": Scheduling::default(),
        "streamOperators": plan::builtin_operator_values(),
        "planningDefaults": plan::planning_defaults(),
        "checkpointDefaults": checkpoint_defaults(),
        "limits": limits(),
    });
    simple_outcome(
        success_response(request_id, result, None, false),
        Audit {
            operation: "capabilities".into(),
            request_id: Some(request_id.into()),
            resource_type: None,
            resource_id: None,
            outcome: "ok",
            detail: None,
            dry_run: false,
        },
    )
}

fn limits() -> Value {
    json!({
        "defaultLimit": DEFAULT_LIMIT,
        "maxLimit": MAX_LIMIT,
        "maxUnits": crate::dispatch::MAX_UNITS,
        "maxWorkerPlugins":crate::dispatch::MAX_WORKER_PLUGINS,
        "maxRequestIdLength": MAX_REQUEST_ID_LEN,
        "maxFrameBytes": MAX_FRAME_BYTES,
        "maxResponseBytes": MAX_RESPONSE_BYTES,
        "maxPluginPayloadBytes": crate::plugin::MAX_PAYLOAD_FILE_BYTES,
    })
}

fn role_name(role: Role) -> &'static str {
    match role {
        Role::Coordinator => "coordinator",
        Role::Worker => "worker",
    }
}

// Keep full catalogs in the cursor-based node API. Oversized aggregate
// health responses report counts and an explicit pointer to the complete list.
fn bounded_health(mut value: Value) -> Value {
    if let Some(workers) = value.get_mut("workers").and_then(Value::as_object_mut)
        && workers
            .values()
            .filter_map(|w| w["resources"]["plugins"].as_array())
            .map(Vec::len)
            .sum::<usize>()
            > 768
    {
        for w in workers.values_mut() {
            if let Some(resources) = w.get_mut("resources").and_then(Value::as_object_mut)
                && let Some(Value::Array(plugins)) = resources.remove("plugins")
            {
                resources.insert("pluginCount".into(), json!(plugins.len()));
                resources.insert("pluginsOmitted".into(), json!(true));
            }
        }
    }
    value
}
fn process_resource(runtime: &Runtime) -> Value {
    json!({
        "id": runtime.node_id,
        "role": role_name(runtime.role),
        "apiVersion": API_VERSION,
        "implementation": "flowra",
        "version": env!("CARGO_PKG_VERSION"),
        "pid": std::process::id(),
        "config": runtime.config_summary,
        "health": bounded_health(runtime.health_snapshot()),
    })
}

fn security_resource(runtime: &Runtime) -> Value {
    runtime
        .config_summary
        .get("security")
        .cloned()
        .unwrap_or_else(|| json!({"nodeId": runtime.node_id}))
}

pub(super) fn node_items(runtime: &Runtime) -> Vec<Value> {
    let health = runtime.health_snapshot();
    let now = unix_ms();
    let mut items = Vec::new();
    let draining: BTreeSet<String> = runtime
        .control
        .as_ref()
        .map(|control| control.draining_ids().into_iter().collect())
        .unwrap_or_default();
    match runtime.role {
        Role::Coordinator => {
            if let Some(workers) = health.get("workers").and_then(Value::as_object) {
                for (id, worker) in workers {
                    let mut item = worker.as_object().cloned().unwrap_or_default();
                    item.insert("id".into(), json!(id));
                    item.entry("resources").or_insert(Value::Null);
                    item.entry("execution").or_insert(Value::Null);
                    item.insert("online".into(), json!(true));
                    item.insert("status".into(), json!("online"));
                    item.insert("draining".into(), json!(draining.contains(id)));
                    if let Some(view) = runtime
                        .control
                        .as_ref()
                        .and_then(|control| control.node_view(id, now))
                    {
                        append_node_view_fields(&mut item, &view);
                    }
                    items.push(Value::Object(item));
                }
            }
        }
        Role::Worker => {
            if let Some(lease) = health.get("lease").and_then(Value::as_object)
                && !lease.is_empty()
            {
                let mut item = lease.clone();
                item.insert("id".into(), json!(runtime.node_id));
                item.entry("resources").or_insert(Value::Null);
                item.entry("execution").or_insert(Value::Null);
                item.insert("draining".into(), json!(false));
                items.push(Value::Object(item));
            }
        }
    }
    items.sort_by(|a, b| a["id"].as_str().cmp(&b["id"].as_str()));
    items
}

/// Project the bounded directory fields shared by online and offline items.
fn append_node_view_fields(item: &mut Map<String, Value>, view: &NodeView) {
    let record = &view.record;
    item.insert("online".into(), json!(view.online));
    item.insert(
        "status".into(),
        json!(if view.online { "online" } else { "offline" }),
    );
    item.insert("firstSeenAtMs".into(), json!(record.first_seen_at_ms));
    item.insert("onlineSinceAtMs".into(), json!(record.online_since_at_ms));
    item.insert("lastSeenAtMs".into(), json!(record.last_seen_at_ms));
    item.insert(
        "lastHeartbeatAtMs".into(),
        json!(record.last_heartbeat_at_ms),
    );
    item.insert("lastOfflineAtMs".into(), json!(record.last_offline_at_ms));
    item.insert("leaseExpiresAtMs".into(), json!(record.lease_expires_at_ms));
    item.insert("leaseRemainingMs".into(), json!(view.lease_remaining_ms));
    item.insert("onlineForMs".into(), json!(view.online_for_ms));
    item.insert("leaseMs".into(), json!(record.lease_ms));
    item.insert("protocolMin".into(), json!(record.protocol_min));
    item.insert("protocolMax".into(), json!(record.protocol_max));
    item.insert("workerVersion".into(), json!(record.worker_version));
    item.insert("hostMetrics".into(), json!(record.host_metrics));
    item.insert("sessionCount".into(), json!(record.session_count));
    item.insert("resumeCount".into(), json!(record.resume_count));
    item.insert("disconnectCount".into(), json!(record.disconnect_count));
}

fn node_item_from_view(view: &NodeView) -> Value {
    let record = &view.record;
    let mut item = Map::new();
    item.insert("id".into(), json!(record.id));
    item.insert("instance".into(), json!(record.instance));
    item.insert("session".into(), json!(record.session));
    item.insert("seq".into(), json!(record.seq));
    item.insert("resources".into(), json!(record.resources));
    item.insert("execution".into(), json!(record.execution));
    append_node_view_fields(&mut item, view);
    Value::Object(item)
}

fn node_capacity(record: &crate::control::NodeRecord) -> Value {
    let execution = record.execution.as_ref();
    let from_execution = execution.is_some();
    let registered = record.resources.as_ref();
    let capacity = execution
        .and_then(|value| value.get("capacity"))
        .cloned()
        .or_else(|| {
            registered.map(|resources| {
                json!({
                    "slots": resources.get("slots"),
                    "cpuMillis": resources.get("cpuMillis"),
                    "memoryMiB": resources.get("memoryMiB"),
                })
            })
        })
        .unwrap_or(Value::Null);
    json!({
        "capacity": capacity,
        "used": execution.and_then(|value| value.get("reserved")),
        "free": execution.and_then(|value| value.get("free")),
        "source": if from_execution { "execution" } else { "registration" },
        "note": if from_execution {
            "容量与已占/余量来自 Worker 最近一次执行快照（调度预留账本），不是宿主 OS 实测；宿主实测见 samples。"
        } else {
            "尚未收到执行快照：只展示注册容量，已占与余量暂无数据。"
        },
    })
}

fn node_plugins(
    record: &crate::control::NodeRecord,
    tasks: &Value,
    current_jobs: Option<&Value>,
    online: bool,
) -> Value {
    let registered: Vec<Value> = record
        .resources
        .as_ref()
        .and_then(|resources| resources.get("plugins"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let current: Vec<Value> = current_jobs
        .and_then(|value| value.get("items"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let mut referenced: BTreeMap<String, (Value, Vec<String>)> = BTreeMap::new();
    for job in &current {
        let Some(plugin) = job.get("plugin") else {
            continue;
        };
        let Some(key) = plugin
            .get("id")
            .and_then(Value::as_str)
            .zip(plugin.get("version").and_then(Value::as_str))
            .map(|(id, version)| format!("{id}@{version}"))
        else {
            continue;
        };
        let entry = referenced
            .entry(key)
            .or_insert_with(|| (plugin.clone(), Vec::new()));
        if let Some(job_id) = job.get("job_id").and_then(Value::as_str) {
            entry.1.push(job_id.to_owned());
        }
    }
    let usage_items: Vec<Value> = referenced
        .into_values()
        .map(|(plugin, job_ids)| {
            let mut item = plugin;
            if let Some(object) = item.as_object_mut() {
                object.insert("jobIds".into(), json!(job_ids));
            }
            item
        })
        .collect();
    let usage = if tasks.get("available") == Some(&json!(true)) {
        json!({
            "available": true,
            "source": "当前活动作业引用的插件（来自调度器活动分配）",
            "referencedByActiveTasks": usage_items,
            "note": "作业引用不等于运行时已加载；实际加载/实例化清单见 runtime（T12 本机运行时注册表快照）。",
        })
    } else {
        json!({
            "available": false,
            "reason": tasks.get("reason").cloned().unwrap_or(Value::Null),
            "note": "当前身份或调度状态无法读取活动作业引用；仅展示注册目录。",
        })
    };
    let runtime = match record
        .execution
        .as_ref()
        .and_then(|execution| execution.get("runtime"))
        .cloned()
    {
        Some(mut value) if value.get("available") == Some(&json!(true)) => {
            value["online"] = json!(online);
            value["reportedAtMs"] = json!(record.last_heartbeat_at_ms);
            if !online {
                // A dead or disconnected Worker is not currently running
                // plugin code. Keep the last observed summary only as a
                // clearly labelled historical report; never present stale
                // module/process lists as live residency.
                value["lastReported"] = json!({
                    "state": value.get("state").cloned().unwrap_or(Value::Null),
                    "loadedArtifacts": value.get("loadedArtifacts").cloned().unwrap_or(Value::Null),
                    "releasingArtifacts": value.get("releasingArtifacts").cloned().unwrap_or(Value::Null),
                    "activeReferences": value.get("activeReferences").cloned().unwrap_or(Value::Null),
                    "activeInstances": value.get("activeInstances").cloned().unwrap_or(Value::Null),
                    "activeProcesses": value.get("activeProcesses").cloned().unwrap_or(Value::Null),
                    "artifacts": value.get("artifacts").cloned().unwrap_or(json!([])),
                    "processes": value.get("processes").cloned().unwrap_or(json!([])),
                    "generatedAtMs": value.get("generatedAtMs").cloned().unwrap_or(Value::Null),
                });
                value["state"] = json!("offline");
                value["stale"] = json!(true);
                value["loadedArtifacts"] = json!(0);
                value["releasingArtifacts"] = json!(0);
                value["residentArtifacts"] = json!(0);
                value["residentModuleBytes"] = json!(0);
                value["activeReferences"] = json!(0);
                value["activeInstances"] = json!(0);
                value["activeProcesses"] = json!(0);
                value["moduleCount"] = json!(0);
                value["artifacts"] = json!([]);
                value["modules"] = json!([]);
                value["instances"] = json!([]);
                value["processes"] = json!([]);
                value["note"] = json!(
                    "Worker 当前离线：当前驻留/引用/实例按 0 计，最后一次心跳的上报保留在 lastReported 中仅供参考，不代表当前状态；重连/重启后以新的真实清单为准。"
                );
            } else {
                value["stale"] = json!(false);
            }
            value
        }
        Some(value) => value,
        None => json!({
            "available": false,
            "state": "not_reported",
            "reason": if record.execution.is_some() { "runtime_not_configured" } else { "no_execution_snapshot" },
            "online": online,
            "note": "该 Worker 尚未上报运行时清单（未配置插件存储或版本不支持）；注册目录仍不是已加载清单。",
        }),
    };
    json!({
        "registered": registered,
        "registeredCount": registered.len(),
        "limit": crate::dispatch::MAX_WORKER_PLUGINS,
        "source": "Worker 注册目录快照（resources.plugins）",
        "runtime": runtime,
        "usage": usage,
    })
}

fn node_samples(record: &crate::control::NodeRecord) -> Value {
    let samples: Vec<Value> = record.samples.iter().cloned().collect();
    let latest = samples
        .last()
        .and_then(|sample| sample.get("sampledAtMs"))
        .cloned()
        .unwrap_or(Value::Null);
    let reason = if !samples.is_empty() {
        Value::Null
    } else if record.host_metrics == Some(false) {
        json!("sampling_disabled")
    } else if record.host_metrics == Some(true) {
        json!("no_samples_yet")
    } else {
        json!("not_reported")
    };
    json!({
        "intervalMs": crate::host::SAMPLE_INTERVAL_MS,
        "retention": MAX_NODE_SAMPLES,
        "items": samples,
        "count": samples.len(),
        "latestAtMs": latest,
        "available": !samples.is_empty(),
        "reason": reason,
        "note": "Worker 每 2 秒采样一次宿主 CPU、内存、磁盘与网络并在心跳中上报；缺失值保持 null，不补零。",
    })
}

fn node_config(record: &crate::control::NodeRecord) -> Value {
    let resources = record.resources.as_ref();
    let field = |key: &str| {
        resources
            .and_then(|value| value.get(key))
            .cloned()
            .unwrap_or(Value::Null)
    };
    let agent = record
        .execution
        .as_ref()
        .and_then(|value| value.get("agent"));
    json!({
        "redacted": true,
        "source": "Worker 注册与心跳上报的调度元数据；不读取 Worker 本地配置文件",
        "nodeId": record.id,
        "instance": record.instance,
        "session": record.session,
        "pool": field("pool"),
        "labels": field("labels"),
        "capabilities": field("capabilities"),
        "exchangePeers": field("exchangePeers"),
        "slots": field("slots"),
        "cpuMillis": field("cpuMillis"),
        "memoryMiB": field("memoryMiB"),
        "protocol": {
            "negotiated": crate::control::wire_version(),
            "min": record.protocol_min,
            "max": record.protocol_max,
        },
        "heartbeat": {
            "intervalMs": 500,
            "leaseMs": record.lease_ms,
        },
        "hostMetrics": record.host_metrics,
        "platform": {
            "os": agent.and_then(|value| value.get("os")).cloned().unwrap_or(Value::Null),
            "osVersion": agent.and_then(|value| value.get("osVersion")).cloned().unwrap_or(Value::Null),
            "kernelVersion": agent.and_then(|value| value.get("kernelVersion")).cloned().unwrap_or(Value::Null),
        },
        "omitted": ["secrets", "tokens", "connectionStrings", "privateKeys", "localConfigFile", "managementTokens"],
        "note": "只读展示注册与会话元数据；密钥、令牌、连接串、私钥与本地配置文件内容不进入 Coordinator 存储，也不由该接口返回。",
    })
}

fn node_detail(
    runtime: &Runtime,
    store: &mut Store,
    caller: &Caller,
    id: &str,
) -> Result<Value, ApiError> {
    let Some(control) = runtime.control.as_ref() else {
        return Err(ApiError::failed("resource_not_found"));
    };
    let now = unix_ms();
    let Some(view) = control.node_view(id, now) else {
        return Err(ApiError::failed("resource_not_found"));
    };
    let record = &view.record;
    let can_read_jobs = caller.readable("job");
    let can_read_events =
        !caller.restricted() && !matches!(caller.role, CallerRole::Designer | CallerRole::Operator);
    let current_jobs = if can_read_jobs && runtime.has_dispatch() {
        match runtime.node_jobs(id, "current", 0, 200) {
            Ok(value) => Some(value),
            Err(reason) => {
                let _ = reason;
                None
            }
        }
    } else {
        None
    };
    let tasks = if !can_read_jobs {
        json!({
            "available": false,
            "reason": "permission_denied",
            "note": "当前身份无权限读取当前分配与历史作业。",
        })
    } else if !runtime.has_dispatch() {
        json!({
            "available": false,
            "reason": "dispatch_unavailable",
            "note": "Coordinator 未启用调度作业存储，无法展示当前分配与历史。",
        })
    } else {
        match &current_jobs {
            Some(value) => json!({
                "available": true,
                "currentCount": value["total"],
                "current": value["items"].as_array().map_or_else(Vec::new, |items| {
                    items.iter().take(8).cloned().collect()
                }),
                "historyAvailable": true,
                "historyQuery": format!("worker={id}&scope=history"),
                "note": "当前分配来自调度器活动作业；历史作业见 resources.list job --filter worker=… --filter scope=history（分页有界）。",
            }),
            None => json!({
                "available": false,
                "reason": "dispatch_error",
                "note": "调度器当前无法读取活动作业；请稍后重试。",
            }),
        }
    };
    let audit = if can_read_events {
        store
            .list_events_filtered(0, None, None, None, Some("node"), Some(id), 8)
            .ok()
            .map(|(items, _)| items)
    } else {
        None
    };
    let lifecycle: Vec<Value> = record.lifecycle.iter().cloned().collect();
    let active_allocations = current_jobs
        .as_ref()
        .and_then(|value| value.get("total"))
        .cloned()
        .unwrap_or(Value::Null);
    let mut detail = node_item_from_view(&view);
    if let Some(object) = detail.as_object_mut() {
        object.insert("role".into(), json!("worker"));
        object.insert(
            "protocolVersion".into(),
            json!(if record.protocol_max == 0 {
                crate::control::wire_version()
            } else {
                record.protocol_max
            }),
        );
        object.insert("capacity".into(), node_capacity(record));
        object.insert("samples".into(), node_samples(record));
        object.insert(
            "plugins".into(),
            node_plugins(record, &tasks, current_jobs.as_ref(), view.online),
        );
        object.insert("tasks".into(), tasks);
        object.insert(
            "events".into(),
            json!({
                "available": can_read_events,
                "reason": if can_read_events { Value::Null } else { json!("permission_denied") },
                "note": if can_read_events {
                    "audit 为最近 8 条以该 Worker 为目标的审计事件；完整分页见 /api/v1/nodes/{id}/events。"
                } else {
                    "当前身份无权限读取审计事件；仅展示节点生命周期事件。"
                },
                "lifecycle": lifecycle,
                "audit": audit,
            }),
        );
        object.insert("config".into(), node_config(record));
        let maintenance_state =
            maintenance::state_view(store, caller, id, active_allocations.clone());
        object.insert("draining".into(), maintenance_state["draining"].clone());
        object.insert("maintenance".into(), maintenance_state);
        object.insert(
            "links".into(),
            json!({
                "task": {
                    "available": false,
                    "owner": "T05",
                    "note": "独立作业/同步任务详情与跨 Worker 追溯由 T05 交付；同步成员可跳转现有同步任务页。",
                },
                "plugin": {
                    "available": true,
                    "owner": "T10–T12",
                    "note": "插件中心版本详情与按任务运行时清单已交付；本页插件分区显示注册目录与真实运行时列表，可跳转插件中心。",
                },
            }),
        );
    }
    Ok(detail)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ListParams {
    resource_type: String,
    #[serde(default)]
    cursor: Option<String>,
    #[serde(default)]
    limit: Option<u32>,
    #[serde(default)]
    filter: BTreeMap<String, String>,
}

fn parse_limit(limit: Option<u32>) -> Result<usize, ApiError> {
    let limit = limit.unwrap_or(DEFAULT_LIMIT as u32) as usize;
    if !(1..=MAX_LIMIT).contains(&limit) {
        return Err(ApiError::invalid("invalid_limit"));
    }
    Ok(limit)
}

fn parse_offset(cursor: Option<&str>) -> Result<usize, ApiError> {
    let Some(cursor) = cursor else {
        return Ok(0);
    };
    if cursor.is_empty() || !cursor.bytes().all(|b| b.is_ascii_digit()) {
        return Err(ApiError::invalid("invalid_cursor"));
    }
    cursor
        .parse::<usize>()
        .map_err(|_| ApiError::invalid("invalid_cursor"))
}

fn check_filters(
    spec: &catalog::ResourceSpec,
    filter: &BTreeMap<String, String>,
) -> Result<(), ApiError> {
    for key in filter.keys() {
        if !spec.filters.contains(&key.as_str()) {
            return Err(ApiError::invalid("unknown_filter").path(format!("/filter/{key}")));
        }
    }
    Ok(())
}

fn page_items(items: Vec<Value>, offset: usize, limit: usize) -> (Vec<Value>, Option<String>) {
    let total = items.len();
    // Keep headroom for the envelope. Advance by the count actually returned.
    let mut page = Vec::new();
    let mut remaining = MAX_RESPONSE_BYTES - 16 * 1024;
    for item in items.into_iter().skip(offset).take(limit) {
        let size = serde_json::to_vec(&item).map_or(MAX_RESPONSE_BYTES, |s| s.len() + 1);
        if !page.is_empty() && size > remaining {
            break;
        }
        remaining = remaining.saturating_sub(size);
        page.push(item);
    }
    let next = offset + page.len();
    (page, (next < total).then(|| next.to_string()))
}

fn filter_matches(item: &Value, key: &str, value: &str) -> bool {
    let Some(found) = item.get(key) else {
        return false;
    };
    match found {
        Value::String(text) => text == value,
        Value::Bool(flag) => flag.to_string() == value,
        Value::Number(number) => number.to_string() == value,
        _ => false,
    }
}

fn handle_resources_list(
    runtime: &Runtime,
    store: &mut Store,
    caller: &Caller,
    request_id: &str,
    params: &Value,
    settings: &Settings,
) -> SimpleOutcome {
    let params: ListParams = match serde_json::from_value(params.clone()) {
        Ok(params) => params,
        Err(_) => {
            return simple_outcome(
                error_response(request_id, &ApiError::invalid("invalid_params"), None),
                Audit {
                    operation: "resources.list".into(),
                    request_id: Some(request_id.into()),
                    resource_type: None,
                    resource_id: None,
                    outcome: "error",
                    detail: Some("invalid_params".into()),
                    dry_run: false,
                },
            );
        }
    };
    let audit = |outcome: &'static str, detail: Option<String>| Audit {
        operation: "resources.list".into(),
        request_id: Some(request_id.into()),
        resource_type: Some(params.resource_type.clone()),
        resource_id: None,
        outcome,
        detail,
        dry_run: false,
    };
    let Some(spec) = resource(&params.resource_type) else {
        return simple_outcome(
            error_response(
                request_id,
                &ApiError::invalid("unknown_resource_type"),
                None,
            ),
            audit("error", Some("unknown_resource_type".into())),
        );
    };
    let limit = match parse_limit(params.limit) {
        Ok(limit) => limit,
        Err(error) => {
            return simple_outcome(
                error_response(request_id, &error, None),
                audit("error", Some(error.code.clone())),
            );
        }
    };
    if let Err(error) = check_filters(spec, &params.filter) {
        return simple_outcome(
            error_response(request_id, &error, None),
            audit("error", Some(error.code.clone())),
        );
    }
    let result: Result<(String, Value), ApiError> = match params.resource_type.as_str() {
        "process" => {
            let offset = match parse_offset(params.cursor.as_deref()) {
                Ok(offset) => offset,
                Err(error) => {
                    return simple_outcome(
                        error_response(request_id, &error, None),
                        audit("error", Some(error.code.clone())),
                    );
                }
            };
            let (items, next) = page_items(vec![process_resource(runtime)], offset, limit);
            Ok((
                "items".into(),
                json!({"items": items, "nextCursor": next, "hasMore": next.is_some()}),
            ))
        }
        "security" => {
            let offset = match parse_offset(params.cursor.as_deref()) {
                Ok(offset) => offset,
                Err(error) => {
                    return simple_outcome(
                        error_response(request_id, &error, None),
                        audit("error", Some(error.code.clone())),
                    );
                }
            };
            let (items, next) = page_items(vec![security_resource(runtime)], offset, limit);
            Ok((
                "items".into(),
                json!({"items": items, "nextCursor": next, "hasMore": next.is_some()}),
            ))
        }
        "node" => {
            let include_offline = match params.filter.get("includeOffline").map(String::as_str) {
                None | Some("false") | Some("0") => false,
                Some("true") | Some("1") => true,
                Some(_) => {
                    let error = ApiError::invalid("invalid_filter").path("/filter/includeOffline");
                    return simple_outcome(
                        error_response(request_id, &error, None),
                        audit("error", Some(error.code.clone())),
                    );
                }
            };
            let offset = match parse_offset(params.cursor.as_deref()) {
                Ok(offset) => offset,
                Err(error) => {
                    return simple_outcome(
                        error_response(request_id, &error, None),
                        audit("error", Some(error.code.clone())),
                    );
                }
            };
            let mut items = node_items(runtime);
            if include_offline
                && runtime.role == Role::Coordinator
                && let Some(control) = runtime.control.as_ref()
            {
                let now = unix_ms();
                for view in control.node_views(now) {
                    let present = items
                        .iter()
                        .any(|item| item["id"].as_str() == Some(view.record.id.as_str()));
                    if !view.online || !present {
                        let mut item = node_item_from_view(&view);
                        item["draining"] = json!(
                            control
                                .draining_ids()
                                .iter()
                                .any(|id| id == &view.record.id)
                        );
                        items.push(item);
                    }
                }
                items.sort_by(|left, right| left["id"].as_str().cmp(&right["id"].as_str()));
            }
            let (items, next) = page_items(items, offset, limit);
            Ok((
                "items".into(),
                json!({"items": items, "nextCursor": next, "hasMore": next.is_some()}),
            ))
        }
        "algorithm" => {
            let offset = match parse_offset(params.cursor.as_deref()) {
                Ok(offset) => offset,
                Err(error) => {
                    return simple_outcome(
                        error_response(request_id, &error, None),
                        audit("error", Some(error.code.clone())),
                    );
                }
            };
            let items = catalog::algorithm_values()
                .as_array()
                .cloned()
                .unwrap_or_default();
            let (items, next) = page_items(items, offset, limit);
            Ok((
                "items".into(),
                json!({"items": items, "nextCursor": next, "hasMore": next.is_some()}),
            ))
        }
        "draft" => {
            let offset = match parse_offset(params.cursor.as_deref()) {
                Ok(offset) => offset,
                Err(error) => {
                    return simple_outcome(
                        error_response(request_id, &error, None),
                        audit("error", Some(error.code.clone())),
                    );
                }
            };
            match store.list_drafts(limit, offset) {
                Ok((records, has_more)) => {
                    let items: Vec<Value> = records.iter().map(draft_summary).collect();
                    let next = has_more.then(|| (offset + limit).to_string());
                    Ok((
                        "items".into(),
                        json!({"items": items, "nextCursor": next, "hasMore": has_more}),
                    ))
                }
                Err(_) => Err(ApiError::failed("management_store_error")),
            }
        }
        "operator" => {
            let offset = match parse_offset(params.cursor.as_deref()) {
                Ok(offset) => offset,
                Err(error) => {
                    return simple_outcome(
                        error_response(request_id, &error, None),
                        audit("error", Some(error.code.clone())),
                    );
                }
            };
            let items = plan::builtin_operator_values()
                .as_array()
                .cloned()
                .unwrap_or_default();
            let (items, next) = page_items(items, offset, limit);
            Ok((
                "items".into(),
                json!({"items": items, "nextCursor": next, "hasMore": next.is_some()}),
            ))
        }
        "plan" => {
            if runtime.role != Role::Coordinator {
                Err(ApiError::failed("resource_not_found"))
            } else {
                match parse_offset(params.cursor.as_deref()) {
                    Err(error) => Err(error),
                    Ok(offset) => match store.list_plans(
                        params.filter.get("taskId").map(String::as_str),
                        limit,
                        offset,
                    ) {
                        Ok((records, has_more)) => {
                            let items: Vec<Value> = records.iter().map(plan_summary).collect();
                            let next = has_more.then(|| (offset + limit).to_string());
                            Ok((
                                "items".into(),
                                json!({"items": items, "nextCursor": next, "hasMore": has_more}),
                            ))
                        }
                        Err(_) => Err(ApiError::failed("management_store_error")),
                    },
                }
            }
        }
        "checkpointRun" | "checkpoint" | "snapshot" => {
            if runtime.role != Role::Coordinator {
                Err(ApiError::failed("resource_not_found"))
            } else {
                let offset = match parse_offset(params.cursor.as_deref()) {
                    Ok(offset) => offset,
                    Err(error) => {
                        return simple_outcome(
                            error_response(request_id, &error, None),
                            audit("error", Some(error.code.clone())),
                        );
                    }
                };
                let Some(checkpoints) = store.checkpoints() else {
                    return simple_outcome(
                        error_response(
                            request_id,
                            &ApiError::unavailable("checkpoints_unavailable"),
                            None,
                        ),
                        audit("error", Some("checkpoints_unavailable".into())),
                    );
                };
                let result = match params.resource_type.as_str() {
                    "checkpointRun" => checkpoints.list_runs(limit, offset),
                    "checkpoint" => checkpoints.list_checkpoints(
                        params.filter.get("runId").map(String::as_str),
                        params.filter.get("state").map(String::as_str),
                        limit,
                        offset,
                    ),
                    _ => checkpoints.list_snapshots(limit, offset),
                }
                .map_err(checkpoint_failure);
                match result {
                    Ok((items, has_more)) => {
                        let next = has_more.then(|| (offset + limit).to_string());
                        Ok((
                            "items".into(),
                            json!({"items": items, "nextCursor": next, "hasMore": has_more}),
                        ))
                    }
                    Err(error) => Err(error),
                }
            }
        }
        "connection" => {
            let offset = match parse_offset(params.cursor.as_deref()) {
                Ok(offset) => offset,
                Err(error) => {
                    return simple_outcome(
                        error_response(request_id, &error, None),
                        audit("error", Some(error.code.clone())),
                    );
                }
            };
            connections::list(runtime, store, settings, caller, &params.filter).map(|items| {
                let (items, next) = page_items(items, offset, limit);
                (
                    "items".into(),
                    json!({
                        "items": items,
                        "nextCursor": next,
                        "hasMore": next.is_some(),
                        "vaultConfigured": settings.vault_configured(),
                    }),
                )
            })
        }
        "sync" => {
            if runtime.role != Role::Coordinator {
                Err(ApiError::failed("resource_not_found"))
            } else {
                let offset = match parse_offset(params.cursor.as_deref()) {
                    Ok(offset) => offset,
                    Err(error) => {
                        return simple_outcome(
                            error_response(request_id, &error, None),
                            audit("error", Some(error.code.clone())),
                        );
                    }
                };
                sync_tasks::list(runtime, store, &params.filter, limit, offset).map(|value| {
                    (
                        "items".into(),
                        json!({
                            "items": value["items"],
                            "nextCursor": value["nextCursor"],
                            "hasMore": value["hasMore"],
                        }),
                    )
                })
            }
        }
        "plugin" => {
            let offset = match parse_offset(params.cursor.as_deref()) {
                Ok(offset) => offset,
                Err(error) => {
                    return simple_outcome(
                        error_response(request_id, &error, None),
                        audit("error", Some(error.code.clone())),
                    );
                }
            };
            let (revision, items) = match runtime.plugin_list() {
                Ok((revision, records)) => (
                    revision,
                    records.iter().map(plugin_summary).collect::<Vec<_>>(),
                ),
                Err(error) => {
                    let error = ApiError::from_plugin(error);
                    return simple_outcome(
                        error_response(request_id, &error, None),
                        audit("error", Some(error.code.clone())),
                    );
                }
            };
            let items: Vec<Value> = items
                .into_iter()
                .filter(|item| {
                    params
                        .filter
                        .iter()
                        .all(|(key, value)| filter_matches(item, key, value))
                })
                .collect();
            let (items, next) = page_items(items, offset, limit);
            Ok((
                "items".into(),
                json!({"items": items, "nextCursor": next, "hasMore": next.is_some(), "revision": revision}),
            ))
        }
        "job" => {
            if runtime.role != Role::Coordinator {
                Err(ApiError::failed("resource_not_found"))
            } else if params.filter.keys().any(|key| {
                matches!(
                    key.as_str(),
                    "status" | "sync" | "group" | "from" | "to" | "q"
                )
            }) || (params.filter.contains_key("page")
                && !(params.filter.contains_key("worker") && params.filter.contains_key("scope")))
            {
                trace::list(runtime, store, caller, &params.filter, limit)
                    .map(|value| ("items".into(), value))
            } else if let Some(worker) = params.filter.get("worker").map(String::as_str) {
                if !crate::config::valid_id(worker) {
                    let error = ApiError::invalid("invalid_worker").path("/filter/worker");
                    return simple_outcome(
                        error_response(request_id, &error, None),
                        audit("error", Some(error.code.clone())),
                    );
                }
                let scope = params
                    .filter
                    .get("scope")
                    .map(String::as_str)
                    .unwrap_or("all");
                if !matches!(scope, "current" | "history" | "all") {
                    let error = ApiError::invalid("invalid_scope").path("/filter/scope");
                    return simple_outcome(
                        error_response(request_id, &error, None),
                        audit("error", Some(error.code.clone())),
                    );
                }
                if !runtime.has_dispatch() {
                    let error = ApiError::unavailable("dispatch_unavailable");
                    return simple_outcome(
                        error_response(request_id, &error, None),
                        audit("error", Some(error.code.clone())),
                    );
                }
                if let Some(page_text) = params.filter.get("page") {
                    let page = match page_text.parse::<usize>() {
                        Ok(page) if (1..=1_000).contains(&page) => page,
                        _ => {
                            let error = ApiError::invalid("invalid_page").path("/filter/page");
                            return simple_outcome(
                                error_response(request_id, &error, None),
                                audit("error", Some(error.code.clone())),
                            );
                        }
                    };
                    match runtime.node_jobs_page(worker, scope, page, limit) {
                        Ok(value) => Ok(("items".into(), value)),
                        Err(reason) => Err(job_failure(reason)),
                    }
                } else {
                    let offset = match parse_offset(params.cursor.as_deref()) {
                        Ok(offset) => offset,
                        Err(error) => {
                            return simple_outcome(
                                error_response(request_id, &error, None),
                                audit("error", Some(error.code.clone())),
                            );
                        }
                    };
                    match runtime.node_jobs(worker, scope, offset, limit) {
                        Ok(value) => Ok(("items".into(), value)),
                        Err(reason) => Err(job_failure(reason)),
                    }
                }
            } else if params.filter.contains_key("scope") || params.filter.contains_key("page") {
                let error = ApiError::invalid("invalid_filter").path("/filter/scope");
                return simple_outcome(
                    error_response(request_id, &error, None),
                    audit("error", Some(error.code.clone())),
                );
            } else if !runtime.has_dispatch() {
                let offset = match parse_offset(params.cursor.as_deref()) {
                    Ok(offset) => offset,
                    Err(error) => {
                        return simple_outcome(
                            error_response(request_id, &error, None),
                            audit("error", Some(error.code.clone())),
                        );
                    }
                };
                let all = match runtime.list_jobs(usize::MAX, 0) {
                    Ok(all) => all,
                    Err(reason) => {
                        return simple_outcome(
                            error_response(request_id, &job_failure(reason), None),
                            audit("error", Some(reason.into())),
                        );
                    }
                };
                let (items, next) = page_items(all, offset, limit);
                Ok((
                    "items".into(),
                    json!({"items": items, "nextCursor": next, "hasMore": next.is_some()}),
                ))
            } else {
                let offset = match parse_offset(params.cursor.as_deref()) {
                    Ok(offset) => offset,
                    Err(error) => {
                        return simple_outcome(
                            error_response(request_id, &error, None),
                            audit("error", Some(error.code.clone())),
                        );
                    }
                };
                match runtime.list_jobs(limit + 1, offset) {
                    Ok(mut items) => {
                        let has_more = items.len() > limit;
                        items.truncate(limit);
                        let next = has_more.then(|| (offset + limit).to_string());
                        Ok((
                            "items".into(),
                            json!({"items": items, "nextCursor": next, "hasMore": has_more}),
                        ))
                    }
                    Err(reason) => Err(job_failure(reason)),
                }
            }
        }
        "operation" => {
            let offset = match parse_offset(params.cursor.as_deref()) {
                Ok(offset) => offset,
                Err(error) => {
                    return simple_outcome(
                        error_response(request_id, &error, None),
                        audit("error", Some(error.code.clone())),
                    );
                }
            };
            match store.list_operations(
                params.filter.get("operation").map(String::as_str),
                params.filter.get("identity").map(String::as_str),
                params.filter.get("status").map(String::as_str),
                limit,
                offset,
            ) {
                Ok((items, has_more)) => {
                    let next = has_more.then(|| (offset + limit).to_string());
                    Ok((
                        "items".into(),
                        json!({"items": items, "nextCursor": next, "hasMore": has_more}),
                    ))
                }
                Err(_) => Err(ApiError::failed("management_store_error")),
            }
        }
        "event" => {
            let cursor = params.cursor.as_deref().unwrap_or("0");
            let after = match cursor.parse::<u64>() {
                Ok(value) => value,
                Err(_) => {
                    let error = ApiError::invalid("invalid_cursor");
                    return simple_outcome(
                        error_response(request_id, &error, None),
                        audit("error", Some(error.code.clone())),
                    );
                }
            };
            match store.list_events_filtered(
                after,
                params.filter.get("identity").map(String::as_str),
                params.filter.get("operation").map(String::as_str),
                params.filter.get("outcome").map(String::as_str),
                params.filter.get("resourceType").map(String::as_str),
                params.filter.get("resourceId").map(String::as_str),
                limit,
            ) {
                Ok((items, has_more)) => {
                    let last = items
                        .last()
                        .and_then(|item| item["seq"].as_u64())
                        .unwrap_or(after);
                    Ok((
                        "items".into(),
                        json!({"items": items, "nextCursor": last.to_string(), "hasMore": has_more}),
                    ))
                }
                Err(_) => Err(ApiError::failed("management_store_error")),
            }
        }
        _ => Err(ApiError::failed("resource_not_implemented")),
    };
    match result {
        Ok((_, result)) => {
            let _ = caller;
            simple_outcome(
                success_response(request_id, result, None, false),
                audit("ok", None),
            )
        }
        Err(error) => simple_outcome(
            error_response(request_id, &error, None),
            audit("error", Some(error.code.clone())),
        ),
    }
}

fn job_failure(reason: &'static str) -> ApiError {
    match reason {
        "job_conflict" => ApiError::conflict("job_conflict"),
        "snapshot_worker_required" | "sink_worker_required" => {
            ApiError::invalid(reason).path("/placement")
        }
        "unsupported_algorithm" | "invalid_job" => ApiError::invalid(reason),
        "dispatch_unavailable" => ApiError::unavailable("dispatch_unavailable"),
        "queue_full" => ApiError::unavailable("queue_full"),
        "run_not_found" => ApiError::failed("run_not_found"),
        "job_not_found" => ApiError::failed("job_not_found"),
        other => ApiError::failed(other),
    }
}

fn draft_summary(value: &Value) -> Value {
    json!({
        "id": value["id"],
        "revision": value["revision"],
        "name": value["name"],
        "createdAtMs": value["createdAtMs"],
        "updatedAtMs": value["updatedAtMs"],
        "nodeCount": value["nodes"].as_array().map_or(0, Vec::len),
    })
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct GetParams {
    resource_type: String,
    id: String,
}

fn handle_resources_get(
    runtime: &Runtime,
    store: &mut Store,
    caller: &Caller,
    request_id: &str,
    params: &Value,
    settings: &Settings,
) -> SimpleOutcome {
    let params: GetParams = match serde_json::from_value(params.clone()) {
        Ok(params) => params,
        Err(_) => {
            return simple_outcome(
                error_response(request_id, &ApiError::invalid("invalid_params"), None),
                Audit {
                    operation: "resources.get".into(),
                    request_id: Some(request_id.into()),
                    resource_type: None,
                    resource_id: None,
                    outcome: "error",
                    detail: Some("invalid_params".into()),
                    dry_run: false,
                },
            );
        }
    };
    let audit = |outcome: &'static str, detail: Option<String>| Audit {
        operation: "resources.get".into(),
        request_id: Some(request_id.into()),
        resource_type: Some(params.resource_type.clone()),
        resource_id: Some(sanitize_label(&params.id)),
        outcome,
        detail,
        dry_run: false,
    };
    let result: Result<Value, ApiError> = (|| -> Result<Value, ApiError> {
        match params.resource_type.as_str() {
            "process" => {
                if params.id == runtime.node_id {
                    Ok(process_resource(runtime))
                } else {
                    Err(ApiError::failed("resource_not_found"))
                }
            }
            "security" => {
                if params.id == runtime.node_id {
                    Ok(security_resource(runtime))
                } else {
                    Err(ApiError::failed("resource_not_found"))
                }
            }
            "node" => {
                if runtime.role == Role::Worker {
                    node_items(runtime)
                        .into_iter()
                        .find(|item| item["id"].as_str() == Some(params.id.as_str()))
                        .ok_or_else(|| ApiError::failed("resource_not_found"))
                } else {
                    node_detail(runtime, store, caller, &params.id)
                }
            }
            "job" => {
                if runtime.role != Role::Coordinator {
                    Err(ApiError::failed("resource_not_found"))
                } else {
                    let job = match runtime.execute(Command::Status(params.id.clone())) {
                        Ok(value) if value["event"] == "job" => Some(value),
                        Ok(_) => None,
                        Err(_) => None,
                    };
                    let job = match job {
                        Some(job) => job,
                        None => match runtime.find_run(&params.id) {
                            Ok(Some(job)) => job,
                            Ok(None) => return Err(ApiError::failed("resource_not_found")),
                            Err(reason) => return Err(job_failure(reason)),
                        },
                    };
                    let mut job = job;
                    job.as_object_mut()
                        .map(|object| object.entry("run_id").or_insert(Value::Null));
                    trace::attach(runtime, store, caller, job)
                }
            }
            "plugin" => {
                let (id, version) = params
                    .id
                    .rsplit_once('@')
                    .ok_or_else(|| ApiError::invalid("invalid_resource_id"))?;
                let (revision, record) = runtime
                    .plugin_record(id, version)
                    .map_err(ApiError::from_plugin)?;
                let record = record.ok_or_else(|| ApiError::failed("resource_not_found"))?;
                plugin_catalog::detail(runtime, store, caller, &record, revision)
            }
            "algorithm" => {
                let id = params
                    .id
                    .split_once('@')
                    .map_or(params.id.as_str(), |(id, _)| id);
                catalog::algorithm_values()
                    .as_array()
                    .and_then(|items| items.iter().find(|item| item["id"] == id).cloned())
                    .ok_or_else(|| ApiError::failed("resource_not_found"))
            }
            "draft" => store
                .draft(&params.id)
                .map_err(|_| ApiError::failed("management_store_error"))?
                .ok_or_else(|| ApiError::failed("resource_not_found")),
            "operator" => plan::operator_resource(&params.id)
                .ok_or_else(|| ApiError::failed("resource_not_found")),
            "plan" => {
                if runtime.role != Role::Coordinator {
                    Err(ApiError::failed("resource_not_found"))
                } else if !params.id.contains('@') {
                    Err(ApiError::invalid("invalid_resource_id"))
                } else {
                    store
                        .plan(&params.id)
                        .map_err(|_| ApiError::failed("management_store_error"))?
                        .ok_or_else(|| ApiError::failed("resource_not_found"))
                }
            }
            "connection" => connections::get(runtime, store, settings, caller, &params.id),
            "sync" => {
                if runtime.role != Role::Coordinator {
                    Err(ApiError::failed("resource_not_found"))
                } else {
                    sync_tasks::detail(runtime, store, &params.id).map_err(|error| {
                        if error.code == "resource_not_found" {
                            ApiError::failed("resource_not_found")
                        } else {
                            error
                        }
                    })
                }
            }
            "checkpointRun" | "checkpoint" | "snapshot" => {
                if runtime.role != Role::Coordinator {
                    Err(ApiError::failed("resource_not_found"))
                } else {
                    let checkpoints = store
                        .checkpoints()
                        .ok_or_else(|| ApiError::unavailable("checkpoints_unavailable"))?;
                    match params.resource_type.as_str() {
                        "checkpointRun" => checkpoints.run_detail(&params.id),
                        "checkpoint" => {
                            let Some((run_id, checkpoint_id)) = params.id.rsplit_once('@') else {
                                return Err(ApiError::invalid("invalid_resource_id"));
                            };
                            let Ok(checkpoint_id) = checkpoint_id.parse::<u64>() else {
                                return Err(ApiError::invalid("invalid_resource_id"));
                            };
                            checkpoints.checkpoint_detail(run_id, checkpoint_id)
                        }
                        _ => checkpoints.snapshot_detail(&params.id),
                    }
                    .map_err(checkpoint_failure)
                }
            }
            "operation" => store
                .operation(&params.id)
                .map_err(|_| ApiError::failed("management_store_error"))?
                .ok_or_else(|| ApiError::failed("resource_not_found")),
            "event" => {
                let seq = params
                    .id
                    .parse::<u64>()
                    .map_err(|_| ApiError::invalid("invalid_resource_id"))?;
                store
                    .get_event(seq)
                    .map_err(|_| ApiError::failed("management_store_error"))?
                    .ok_or_else(|| ApiError::failed("resource_not_found"))
            }
            _ => Err(ApiError::invalid("unknown_resource_type")),
        }
    })();
    match result {
        Ok(resource) => simple_outcome(
            success_response(
                request_id,
                json!({"resourceType": params.resource_type, "id": params.id, "resource": resource}),
                None,
                false,
            ),
            audit("ok", None),
        ),
        Err(error) => simple_outcome(
            error_response(request_id, &error, None),
            audit("error", Some(error.code.clone())),
        ),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct EventsParams {
    #[serde(default)]
    cursor: Option<String>,
    #[serde(default)]
    limit: Option<u32>,
    #[serde(default)]
    filter: BTreeMap<String, String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct EventsSearchInput {
    #[serde(default)]
    identity: Option<String>,
    #[serde(default)]
    operation: Option<String>,
    #[serde(default)]
    outcome: Option<String>,
    #[serde(default)]
    resource_type: Option<String>,
    #[serde(default)]
    resource_id: Option<String>,
    #[serde(default)]
    request_id: Option<String>,
    #[serde(default)]
    from: Option<u64>,
    #[serde(default)]
    to: Option<u64>,
    #[serde(default)]
    page: Option<u64>,
    #[serde(default)]
    limit: Option<u64>,
}

fn events_search(store: &Store, input: &Value) -> Result<Value, ApiError> {
    let parsed: EventsSearchInput = serde_json::from_value(input.clone())
        .map_err(|_| ApiError::invalid("invalid_input").path("/"))?;
    let check =
        |value: &Option<String>, path: &str, max: usize, safe: bool| -> Result<(), ApiError> {
            if let Some(value) = value
                && (value.is_empty()
                    || value.len() > max
                    || (safe
                        && !value.bytes().all(|byte| {
                            byte.is_ascii_alphanumeric()
                                || matches!(byte, b'.' | b'_' | b'-' | b':')
                        }))
                    || value.chars().any(char::is_control))
            {
                return Err(ApiError::invalid("invalid_filter").path(path));
            }
            Ok(())
        };
    check(&parsed.identity, "/identity", 128, false)?;
    check(&parsed.operation, "/operation", 128, true)?;
    check(&parsed.outcome, "/outcome", 32, true)?;
    check(&parsed.resource_type, "/resourceType", 64, true)?;
    check(&parsed.resource_id, "/resourceId", 128, false)?;
    if let Some(request_id) = &parsed.request_id
        && !valid_request_id(request_id)
    {
        return Err(ApiError::invalid("invalid_filter").path("/requestId"));
    }
    let page = parsed.page.unwrap_or(1);
    if !(1..=1000).contains(&page) {
        return Err(ApiError::invalid("invalid_page").path("/page"));
    }
    let limit = parsed.limit.unwrap_or(20);
    if !(1..=100).contains(&limit) {
        return Err(ApiError::invalid("invalid_limit").path("/limit"));
    }
    if let (Some(from), Some(to)) = (parsed.from, parsed.to)
        && from > to
    {
        return Err(ApiError::invalid("invalid_range").path("/from"));
    }
    let query = EventQuery {
        identity: parsed.identity.as_deref(),
        operation: parsed.operation.as_deref(),
        outcome: parsed.outcome.as_deref(),
        resource_type: parsed.resource_type.as_deref(),
        resource_id: parsed.resource_id.as_deref(),
        request_id: parsed.request_id.as_deref(),
        from_ms: parsed.from,
        to_ms: parsed.to,
        page: page as usize,
        limit: limit as usize,
    };
    let EventPage {
        items,
        total,
        scanned,
        scan_limited,
        has_more,
    } = store
        .search_events(&query)
        .map_err(|_| ApiError::failed("management_store_error"))?;
    let retention = store
        .event_retention()
        .unwrap_or_else(|_| json!({"available": false, "reason": "audit_unavailable"}));
    Ok(json!({
        "schema": "flowra.events@1",
        "generatedAtMs": unix_ms(),
        "filters": {
            "identity": parsed.identity,
            "operation": parsed.operation,
            "outcome": parsed.outcome,
            "resourceType": parsed.resource_type,
            "resourceId": parsed.resource_id,
            "requestId": parsed.request_id,
            "from": parsed.from,
            "to": parsed.to,
        },
        "items": items,
        "page": page,
        "pageSize": limit,
        "total": total,
        "hasMore": has_more,
        "nextCursor": has_more.then(|| (page + 1).to_string()),
        "scanned": scanned,
        "scanLimited": scan_limited,
        "retention": retention,
        "note": "按 seq 倒序分页（最新在前）；支持按人/操作/结果/对象/请求号/时间筛选。共享存储最多回溯扫描 20000 条，达到上限时 scanLimited=true 且 total=null。",
    }))
}

fn handle_events_list(
    _runtime: &Runtime,
    store: &mut Store,
    _caller: &Caller,
    request_id: &str,
    params: &Value,
) -> SimpleOutcome {
    let params: EventsParams = match serde_json::from_value(params.clone()) {
        Ok(params) => params,
        Err(_) => {
            return simple_outcome(
                error_response(request_id, &ApiError::invalid("invalid_params"), None),
                Audit {
                    operation: "events.list".into(),
                    request_id: Some(request_id.into()),
                    resource_type: Some("event".into()),
                    resource_id: None,
                    outcome: "error",
                    detail: Some("invalid_params".into()),
                    dry_run: false,
                },
            );
        }
    };
    let audit = |outcome: &'static str, detail: Option<String>| Audit {
        operation: "events.list".into(),
        request_id: Some(request_id.into()),
        resource_type: Some("event".into()),
        resource_id: None,
        outcome,
        detail,
        dry_run: false,
    };
    let limit = match parse_limit(params.limit) {
        Ok(limit) => limit,
        Err(error) => {
            return simple_outcome(
                error_response(request_id, &error, None),
                audit("error", Some(error.code.clone())),
            );
        }
    };
    for key in params.filter.keys() {
        if ![
            "identity",
            "operation",
            "outcome",
            "resourceType",
            "resourceId",
        ]
        .contains(&key.as_str())
        {
            let error = ApiError::invalid("unknown_filter").path(format!("/filter/{key}"));
            return simple_outcome(
                error_response(request_id, &error, None),
                audit("error", Some(error.code.clone())),
            );
        }
    }
    let after = match params.cursor.as_deref().unwrap_or("0").parse::<u64>() {
        Ok(value) => value,
        Err(_) => {
            let error = ApiError::invalid("invalid_cursor");
            return simple_outcome(
                error_response(request_id, &error, None),
                audit("error", Some(error.code.clone())),
            );
        }
    };
    match store.list_events_filtered(
        after,
        params.filter.get("identity").map(String::as_str),
        params.filter.get("operation").map(String::as_str),
        params.filter.get("outcome").map(String::as_str),
        params.filter.get("resourceType").map(String::as_str),
        params.filter.get("resourceId").map(String::as_str),
        limit,
    ) {
        Ok((items, has_more)) => {
            let last = items
                .last()
                .and_then(|item| item["seq"].as_u64())
                .unwrap_or(after);
            let result = json!({
                "items": items,
                "nextCursor": last.to_string(),
                "hasMore": has_more,
            });
            simple_outcome(
                success_response(request_id, result, None, false),
                audit("ok", None),
            )
        }
        Err(_) => {
            let error = ApiError::failed("management_store_error");
            simple_outcome(
                error_response(request_id, &error, None),
                audit("error", Some(error.code.clone())),
            )
        }
    }
}

fn handle_operations_status(
    _runtime: &Runtime,
    store: &mut Store,
    _caller: &Caller,
    request_id: &str,
    params: &Value,
) -> SimpleOutcome {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct Params {
        execution_id: String,
    }
    let audit = |outcome: &'static str, detail: Option<String>, id: Option<String>| Audit {
        operation: "operations.status".into(),
        request_id: Some(request_id.into()),
        resource_type: Some("operation".into()),
        resource_id: id,
        outcome,
        detail,
        dry_run: false,
    };
    let params: Params = match serde_json::from_value(params.clone()) {
        Ok(params) => params,
        Err(_) => {
            let error = ApiError::invalid("invalid_params");
            return simple_outcome(
                error_response(request_id, &error, None),
                audit("error", Some(error.code.clone()), None),
            );
        }
    };
    let id = Some(sanitize_label(&params.execution_id));
    match store.operation(&params.execution_id) {
        Ok(Some(operation)) => simple_outcome(
            success_response(request_id, operation, None, false),
            audit("ok", None, id),
        ),
        Ok(None) => {
            let error = ApiError::failed("operation_not_found");
            simple_outcome(
                error_response(request_id, &error, None),
                audit("error", Some(error.code.clone()), id),
            )
        }
        Err(_) => {
            let error = ApiError::failed("management_store_error");
            simple_outcome(
                error_response(request_id, &error, None),
                audit("error", Some(error.code.clone()), id),
            )
        }
    }
}

// ---------------------------------------------------------------------------
// invoke
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct InvokeParams {
    operation: String,
    #[serde(default)]
    request_id: Option<String>,
    #[serde(default)]
    dry_run: bool,
    #[serde(default)]
    confirm: Option<String>,
    #[serde(default = "empty_object")]
    input: Value,
}

fn new_op_id() -> Result<String, ApiError> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).map_err(|_| ApiError::failed("randomness_unavailable"))?;
    Ok(format!("op_{:032x}", u128::from_be_bytes(bytes)))
}

fn new_confirmation_token() -> Result<String, ApiError> {
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).map_err(|_| ApiError::failed("randomness_unavailable"))?;
    let mut token = String::with_capacity(64);
    for byte in bytes {
        use std::fmt::Write;
        let _ = write!(&mut token, "{byte:02x}");
    }
    Ok(token)
}

fn canonical_json(value: &Value, out: &mut String) {
    match value {
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            out.push('{');
            for (index, key) in keys.into_iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                out.push_str(&serde_json::to_string(key).unwrap_or_default());
                out.push(':');
                canonical_json(&map[key], out);
            }
            out.push('}');
        }
        Value::Array(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                canonical_json(item, out);
            }
            out.push(']');
        }
        other => out.push_str(&serde_json::to_string(other).unwrap_or_default()),
    }
}

fn fingerprint(operation: &str, input: &Value) -> String {
    let mut text = String::new();
    text.push_str(operation);
    text.push('\0');
    canonical_json(input, &mut text);
    let mut hasher = Sha256::new();
    hasher.update(text.as_bytes());
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    hex
}

fn invoke_audit(
    spec_id: &str,
    request_id: Option<String>,
    resource: Option<(&str, String)>,
    outcome: &'static str,
    detail: Option<String>,
    dry_run: bool,
) -> Audit {
    Audit {
        operation: spec_id.to_owned(),
        request_id,
        resource_type: resource.as_ref().map(|(kind, _)| (*kind).to_owned()),
        resource_id: resource.map(|(_, id)| sanitize_label(&id)),
        outcome,
        detail,
        dry_run,
    }
}

fn injective_target(
    spec_id: &str,
    runtime: &Runtime,
    input: &Value,
) -> Option<(&'static str, String)> {
    if spec_id.starts_with("drafts.") {
        return input
            .get("id")
            .and_then(Value::as_str)
            .map(|id| ("draft", id.to_owned()));
    }
    if spec_id.starts_with("plugins.") {
        if let Some(upload_id) = input.get("uploadId").and_then(Value::as_str) {
            return Some(("pluginUpload", upload_id.to_owned()));
        }
        if let (Some(id), Some(to_version)) = (
            input.get("id").and_then(Value::as_str),
            input.get("toVersion").and_then(Value::as_str),
        ) {
            return Some(("plugin", format!("{id}@{to_version}")));
        }
        if let (Some(id), Some(version)) = (
            input.get("id").and_then(Value::as_str),
            input.get("version").and_then(Value::as_str),
        ) {
            return Some(("plugin", format!("{id}@{version}")));
        }
        if let Some(path) = input.get("path").and_then(Value::as_str) {
            return Some(("plugin", path.to_owned()));
        }
        return None;
    }
    if spec_id.starts_with("jobs.") || spec_id == "runs.status" {
        if let Some(job_id) = input.get("jobId").and_then(Value::as_str) {
            return Some(("job", job_id.to_owned()));
        }
        if let Some(run_id) = input.get("runId").and_then(Value::as_str) {
            return Some(("job", run_id.to_owned()));
        }
        return None;
    }
    if spec_id.starts_with("process.") {
        return Some(("process", runtime.node_id.clone()));
    }
    if spec_id.starts_with("checkpoints.") {
        if let Some(run_id) = input.get("runId").and_then(Value::as_str) {
            return Some(("checkpointRun", run_id.to_owned()));
        }
        return None;
    }
    if spec_id.starts_with("syncs.") {
        return input
            .get("syncId")
            .and_then(Value::as_str)
            .map(|id| ("sync", id.to_owned()));
    }
    if spec_id.starts_with("connections.") {
        return input
            .get("id")
            .and_then(Value::as_str)
            .map(|id| ("connection", id.to_owned()));
    }
    if spec_id.starts_with("nodes.") {
        return input
            .get("nodeId")
            .and_then(Value::as_str)
            .map(|id| ("node", id.to_owned()));
    }
    None
}

fn invoke_finish(
    runtime: &Runtime,
    store: &mut Store,
    caller: &Caller,
    audit: Audit,
    response: Value,
    post: Option<PostAction>,
) -> (Value, Option<PostAction>) {
    if store
        .record_event(&event_from(runtime, &caller.identity, &audit))
        .is_err()
    {
        eprintln!(r#"{{"event":"audit_result_unconfirmed"}}"#);
    }
    (response, post)
}

fn empty_input(input: &Value) -> Result<(), ApiError> {
    let object = input
        .as_object()
        .ok_or_else(|| ApiError::invalid("invalid_type").path("/"))?;
    if let Some(key) = object.keys().next() {
        return Err(ApiError::invalid("unknown_field").path(format!("/{key}")));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn handle_invoke_request(
    runtime: &Runtime,
    store: &mut Store,
    settings: &Settings,
    caller: &Caller,
    envelope_request_id: &str,
    raw_params: &Value,
    metrics: &ServerMetrics,
    base: &Path,
) -> (Value, Option<PostAction>) {
    let parsed: Result<InvokeParams, _> = serde_json::from_value(raw_params.clone());
    let params = match parsed {
        Ok(mut params) => {
            if params.input.is_null() {
                params.input = empty_object();
            }
            params
        }
        Err(_) => {
            let error = ApiError::invalid("invalid_params");
            let audit = invoke_audit(
                "invoke",
                Some(envelope_request_id.to_owned()),
                None,
                "error",
                Some(error.code.clone()),
                false,
            );
            let response = error_response(envelope_request_id, &error, None);
            return invoke_finish(runtime, store, caller, audit, response, None);
        }
    };
    if let Some(request_id) = &params.request_id
        && !valid_request_id(request_id)
    {
        let error = ApiError::invalid("invalid_request_id");
        let audit = invoke_audit(
            &sanitize_label(&params.operation),
            None,
            None,
            "error",
            Some(error.code.clone()),
            params.dry_run,
        );
        let response = error_response(envelope_request_id, &error, None);
        return invoke_finish(runtime, store, caller, audit, response, None);
    }
    let display_request_id = params
        .request_id
        .clone()
        .unwrap_or_else(|| envelope_request_id.to_owned());
    let target = injective_target(&params.operation, runtime, &params.input);
    let Some(spec) = operation(&params.operation) else {
        let error = ApiError::invalid("unknown_operation");
        let audit = invoke_audit(
            "invoke",
            Some(display_request_id.clone()),
            target,
            "error",
            Some(error.code.clone()),
            params.dry_run,
        );
        let response = error_response(&display_request_id, &error, None);
        return invoke_finish(runtime, store, caller, audit, response, None);
    };
    if let Some(reason) = unavailable_reason(runtime, caller, spec) {
        let error = if reason == "permission_denied" {
            ApiError::denied(reason)
        } else {
            ApiError::unavailable(reason).retryable(false)
        };
        let audit = invoke_audit(
            spec.id,
            Some(display_request_id.clone()),
            target,
            if error.kind == "access_denied" {
                "denied"
            } else {
                "error"
            },
            Some(error.code.clone()),
            params.dry_run,
        );
        let response = error_response(&display_request_id, &error, None);
        return invoke_finish(runtime, store, caller, audit, response, None);
    }
    if params.dry_run && !spec.dry_run {
        let error = ApiError::invalid("dry_run_not_supported");
        let audit = invoke_audit(
            spec.id,
            Some(display_request_id.clone()),
            target,
            "error",
            Some(error.code.clone()),
            true,
        );
        let response = error_response(&display_request_id, &error, None);
        return invoke_finish(runtime, store, caller, audit, response, None);
    }

    if params.dry_run {
        let op_id = match new_op_id() {
            Ok(id) => id,
            Err(error) => {
                let audit = invoke_audit(
                    spec.id,
                    Some(display_request_id.clone()),
                    target,
                    "error",
                    Some(error.code.clone()),
                    true,
                );
                let response = error_response(&display_request_id, &error, None);
                return invoke_finish(runtime, store, caller, audit, response, None);
            }
        };
        let made_at = unix_ms();
        match preview_operation(runtime, &*store, settings, spec, &params.input) {
            Ok(preview) => {
                let mut result = json!({"dryRun": true, "preview": preview});
                if spec.confirmation_required {
                    let token = match new_confirmation_token() {
                        Ok(token) => token,
                        Err(error) => {
                            let audit = invoke_audit(
                                spec.id,
                                Some(display_request_id.clone()),
                                target,
                                "error",
                                Some(error.code.clone()),
                                true,
                            );
                            let response =
                                error_response(&display_request_id, &error, Some(&op_id));
                            return invoke_finish(runtime, store, caller, audit, response, None);
                        }
                    };
                    let expires_at_ms = made_at.saturating_add(settings.confirmation_ttl_ms);
                    let fp = caller.fingerprint(spec.id, &params.input);
                    if store
                        .create_confirmation(&NewConfirmation {
                            token: &token,
                            identity: &caller.identity,
                            operation: spec.id,
                            fingerprint: &fp,
                            summary: &preview,
                            created_at_ms: made_at,
                            expires_at_ms,
                        })
                        .is_err()
                    {
                        let error = ApiError::failed("management_store_error");
                        let audit = invoke_audit(
                            spec.id,
                            Some(display_request_id.clone()),
                            target,
                            "error",
                            Some(error.code.clone()),
                            true,
                        );
                        let response = error_response(&display_request_id, &error, Some(&op_id));
                        return invoke_finish(runtime, store, caller, audit, response, None);
                    }
                    result["confirmation"] = json!({"token": token, "expiresAtMs": expires_at_ms});
                }
                let mut persisted = result.clone();
                if let Some(confirmation) = persisted
                    .get_mut("confirmation")
                    .and_then(Value::as_object_mut)
                {
                    confirmation.remove("token");
                }
                let operation = OperationRecord {
                    id: op_id.clone(),
                    operation: spec.id.into(),
                    identity: caller.identity.clone(),
                    request_id: params.request_id.clone(),
                    status: "dry_run".into(),
                    created_at_ms: made_at,
                    finished_at_ms: Some(unix_ms()),
                    result: Some(persisted),
                    error: None,
                };
                let _ = store.finish_operation(&operation, None);
                let audit = invoke_audit(
                    spec.id,
                    Some(display_request_id.clone()),
                    target,
                    "dry_run",
                    None,
                    true,
                );
                let response = success_response(&display_request_id, result, Some(&op_id), false);
                invoke_finish(runtime, store, caller, audit, response, None)
            }
            Err(error) => {
                let operation = OperationRecord {
                    id: op_id.clone(),
                    operation: spec.id.into(),
                    identity: caller.identity.clone(),
                    request_id: params.request_id.clone(),
                    status: "failed".into(),
                    created_at_ms: made_at,
                    finished_at_ms: Some(unix_ms()),
                    result: None,
                    error: Some(error.to_value()),
                };
                let _ = store.finish_operation(&operation, None);
                let audit = invoke_audit(
                    spec.id,
                    Some(display_request_id.clone()),
                    target,
                    "error",
                    Some(error.code.clone()),
                    true,
                );
                let response = error_response(&display_request_id, &error, Some(&op_id));
                invoke_finish(runtime, store, caller, audit, response, None)
            }
        }
    } else if spec.id == "process.observe" {
        // Audit the read without writing a second copy of every scrape to operation history.
        let result = super::observe::snapshot(runtime, store, &metrics.snapshot(), &params.input);
        let (response, outcome, code) = match result {
            Ok(value) => (
                success_response(&display_request_id, value, None, false),
                "ok",
                None,
            ),
            Err(error) => (
                error_response(&display_request_id, &error, None),
                "error",
                Some(error.code),
            ),
        };
        let audit = invoke_audit(
            spec.id,
            Some(display_request_id),
            target,
            outcome,
            code,
            false,
        );
        invoke_finish(runtime, store, caller, audit, response, None)
    } else if !spec.mutating {
        let op_id = match new_op_id() {
            Ok(id) => id,
            Err(error) => {
                let audit = invoke_audit(
                    spec.id,
                    Some(display_request_id.clone()),
                    target,
                    "error",
                    Some(error.code.clone()),
                    false,
                );
                let response = error_response(&display_request_id, &error, None);
                return invoke_finish(runtime, store, caller, audit, response, None);
            }
        };
        let made_at = unix_ms();
        match execute_read(runtime, &*store, caller, spec, &params.input, metrics) {
            Ok(result) => {
                let operation = OperationRecord {
                    id: op_id.clone(),
                    operation: spec.id.into(),
                    identity: caller.identity.clone(),
                    request_id: params.request_id.clone(),
                    status: "completed".into(),
                    created_at_ms: made_at,
                    finished_at_ms: Some(unix_ms()),
                    result: Some(result.clone()),
                    error: None,
                };
                let _ = store.finish_operation(&operation, None);
                let audit = invoke_audit(
                    spec.id,
                    Some(display_request_id.clone()),
                    target,
                    "ok",
                    None,
                    false,
                );
                let response = success_response(&display_request_id, result, Some(&op_id), false);
                invoke_finish(runtime, store, caller, audit, response, None)
            }
            Err(error) => {
                let operation = OperationRecord {
                    id: op_id.clone(),
                    operation: spec.id.into(),
                    identity: caller.identity.clone(),
                    request_id: params.request_id.clone(),
                    status: "failed".into(),
                    created_at_ms: made_at,
                    finished_at_ms: Some(unix_ms()),
                    result: None,
                    error: Some(error.to_value()),
                };
                let _ = store.finish_operation(&operation, None);
                let audit = invoke_audit(
                    spec.id,
                    Some(display_request_id.clone()),
                    target,
                    "error",
                    Some(error.code.clone()),
                    false,
                );
                let response = error_response(&display_request_id, &error, Some(&op_id));
                invoke_finish(runtime, store, caller, audit, response, None)
            }
        }
    } else {
        // Actual mutation: require an explicit idempotency key, check replay
        // before consuming a confirmation, then execute and persist the result.
        let Some(request_id) = params.request_id.clone() else {
            let error = ApiError::invalid("request_id_required");
            let audit = invoke_audit(
                spec.id,
                Some(envelope_request_id.to_owned()),
                target,
                "error",
                Some(error.code.clone()),
                false,
            );
            let response = error_response(envelope_request_id, &error, None);
            return invoke_finish(runtime, store, caller, audit, response, None);
        };
        let fp = caller.fingerprint(spec.id, &params.input);
        match store.find_request(&caller.identity, spec.id, &request_id) {
            Ok(Some(stored)) => {
                if stored.fingerprint == fp {
                    let mut response = stored.response;
                    response["replayed"] = json!(true);
                    let audit = invoke_audit(
                        spec.id,
                        Some(request_id.clone()),
                        target,
                        "replayed",
                        None,
                        false,
                    );
                    return invoke_finish(runtime, store, caller, audit, response, None);
                }
                let error = ApiError::conflict("request_conflict");
                let audit = invoke_audit(
                    spec.id,
                    Some(request_id.clone()),
                    target,
                    "error",
                    Some(error.code.clone()),
                    false,
                );
                let response = error_response(&request_id, &error, None);
                return invoke_finish(runtime, store, caller, audit, response, None);
            }
            Ok(None) => {}
            Err(_) => {
                let error = ApiError::unavailable("management_store_unavailable");
                let audit = invoke_audit(
                    spec.id,
                    Some(request_id.clone()),
                    target,
                    "error",
                    Some(error.code.clone()),
                    false,
                );
                let response = error_response(&request_id, &error, None);
                return invoke_finish(runtime, store, caller, audit, response, None);
            }
        }
        if spec.confirmation_required {
            let Some(token) = params.confirm.as_deref() else {
                let error = ApiError::denied("confirmation_required")
                    .message(
                        "invoke with --dry-run first, then pass the returned token with --confirm",
                    )
                    .retryable(false);
                let audit = invoke_audit(
                    spec.id,
                    Some(request_id.clone()),
                    target,
                    "denied",
                    Some(error.code.clone()),
                    false,
                );
                let response = error_response(&request_id, &error, None);
                return invoke_finish(runtime, store, caller, audit, response, None);
            };
            let confirmation: Option<Confirmation> = store.confirmation(token).ok().flatten();
            let Some(confirmation) = confirmation else {
                let error = ApiError::denied("confirmation_invalid").retryable(false);
                let audit = invoke_audit(
                    spec.id,
                    Some(request_id.clone()),
                    target,
                    "denied",
                    Some(error.code.clone()),
                    false,
                );
                let response = error_response(&request_id, &error, None);
                return invoke_finish(runtime, store, caller, audit, response, None);
            };
            if confirmation.identity != caller.identity
                || confirmation.operation != spec.id
                || confirmation.fingerprint != fp
                || confirmation.consumed
            {
                let error = ApiError::denied("confirmation_invalid").retryable(false);
                let audit = invoke_audit(
                    spec.id,
                    Some(request_id.clone()),
                    target,
                    "denied",
                    Some(error.code.clone()),
                    false,
                );
                let response = error_response(&request_id, &error, None);
                return invoke_finish(runtime, store, caller, audit, response, None);
            }
            if confirmation.expires_at_ms <= unix_ms() {
                let error = ApiError::denied("confirmation_expired").retryable(false);
                let audit = invoke_audit(
                    spec.id,
                    Some(request_id.clone()),
                    target,
                    "denied",
                    Some(error.code.clone()),
                    false,
                );
                let response = error_response(&request_id, &error, None);
                return invoke_finish(runtime, store, caller, audit, response, None);
            }
            if !store.consume_confirmation(token).unwrap_or(false) {
                let error = ApiError::denied("confirmation_invalid").retryable(false);
                let audit = invoke_audit(
                    spec.id,
                    Some(request_id.clone()),
                    target,
                    "denied",
                    Some(error.code.clone()),
                    false,
                );
                let response = error_response(&request_id, &error, None);
                return invoke_finish(runtime, store, caller, audit, response, None);
            }
        }
        let op_id = match new_op_id() {
            Ok(id) => id,
            Err(error) => {
                let audit = invoke_audit(
                    spec.id,
                    Some(request_id.clone()),
                    target,
                    "error",
                    Some(error.code.clone()),
                    false,
                );
                let response = error_response(&request_id, &error, None);
                return invoke_finish(runtime, store, caller, audit, response, None);
            }
        };
        let made_at = unix_ms();
        let execution = execute_mutation(
            runtime,
            store,
            settings,
            base,
            caller,
            spec,
            &params.input,
            &op_id,
            &request_id,
        );
        let (status, result, error) = match &execution {
            Ok((value, _)) => ("completed", Some(value.clone()), None),
            Err(error) => ("failed", None, Some(error.to_value())),
        };
        let (response, post) = match &execution {
            Ok((value, post)) => (
                success_response(&request_id, value.clone(), Some(&op_id), false),
                *post,
            ),
            Err(error) => (error_response(&request_id, error, Some(&op_id)), None),
        };
        let operation = OperationRecord {
            id: op_id.clone(),
            operation: spec.id.into(),
            identity: caller.identity.clone(),
            request_id: Some(request_id.clone()),
            status: status.into(),
            created_at_ms: made_at,
            finished_at_ms: Some(unix_ms()),
            result,
            error: error.clone(),
        };
        let index = RequestIndex {
            identity: caller.identity.clone(),
            operation: spec.id.into(),
            request_id: request_id.clone(),
            fingerprint: fp,
            execution_id: op_id.clone(),
            response: response.clone(),
            created_at_ms: made_at,
        };
        if store.finish_operation(&operation, Some(&index)).is_err() {
            let store_error = ApiError::failed("management_write_failed").retryable(true);
            let audit = invoke_audit(
                spec.id,
                Some(request_id.clone()),
                target,
                "error",
                Some(store_error.code.clone()),
                false,
            );
            let response = error_response(&request_id, &store_error, Some(&op_id));
            return invoke_finish(runtime, store, caller, audit, response, None);
        }
        let (outcome, detail) = match &execution {
            Ok(_) => ("ok", None),
            Err(error) => ("error", Some(error.code.clone())),
        };
        let audit = invoke_audit(spec.id, Some(request_id), target, outcome, detail, false);
        invoke_finish(runtime, store, caller, audit, response, post)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RunIdInput {
    run_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PluginInstallInput {
    path: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PluginToggleInput {
    id: String,
    version: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RawPluginRef {
    id: String,
    version: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RawJobSpec {
    job_id: String,
    #[serde(default)]
    units: Option<u8>,
    #[serde(default)]
    capability: Option<String>,
    #[serde(default)]
    plugin: Option<RawPluginRef>,
    #[serde(default)]
    operation: Option<String>,
    #[serde(default)]
    config: Option<Value>,
    #[serde(default)]
    input: Option<Value>,
    #[serde(default)]
    pool: Option<String>,
    #[serde(default)]
    placement: Option<Placement>,
    #[serde(default)]
    per_unit: Option<UnitResources>,
    #[serde(default)]
    priority: Option<Priority>,
    #[serde(default)]
    algorithm: Option<AlgorithmRef>,
    #[serde(default)]
    timeout_ms: Option<u64>,
}

const JOB_SPEC_KEYS: &[&str] = &[
    "jobId",
    "units",
    "capability",
    "plugin",
    "operation",
    "config",
    "input",
    "pool",
    "placement",
    "perUnit",
    "priority",
    "algorithm",
    "timeoutMs",
];

fn submit_from_input(runtime: &Runtime, input: &Value) -> Result<Submit, ApiError> {
    let object = input
        .as_object()
        .ok_or_else(|| ApiError::invalid("invalid_type").path("/"))?;
    for key in object.keys() {
        if !JOB_SPEC_KEYS.contains(&key.as_str()) {
            return Err(ApiError::invalid("unknown_field").path(format!("/{key}")));
        }
    }
    if !object.contains_key("jobId") {
        return Err(ApiError::invalid("required_field").path("/jobId"));
    }
    let raw: RawJobSpec = serde_json::from_value(input.clone())
        .map_err(|_| ApiError::invalid("invalid_input").path("/"))?;
    if !crate::config::valid_id(&raw.job_id) {
        return Err(ApiError::invalid("invalid_job_id").path("/jobId"));
    }
    if let Some(plugin) = raw.plugin {
        let units = raw.units.unwrap_or(1);
        if units != 1 {
            return Err(ApiError::invalid("invalid_job").path("/units"));
        }
        if raw
            .capability
            .as_deref()
            .is_some_and(|capability| capability != PLUGIN)
        {
            return Err(ApiError::invalid("invalid_job").path("/capability"));
        }
        let mut config = raw.config.unwrap_or_else(empty_object);
        if config.is_null() {
            config = empty_object();
        }
        let payload = RunPayload {
            operation: raw.operation,
            config,
            input: raw.input.unwrap_or(Value::Null),
        };
        let run = runtime
            .prepare_run(&plugin.id, &plugin.version, &payload)
            .map_err(ApiError::from_plugin)?;
        Ok(Submit {
            id: raw.job_id,
            units: 1,
            capability: PLUGIN.to_owned(),
            pool: raw.pool.unwrap_or_else(|| DEFAULT_POOL.to_owned()),
            placement: raw.placement.unwrap_or_default(),
            per_unit: raw.per_unit.unwrap_or_default(),
            priority: raw.priority.unwrap_or_default(),
            algorithm: raw.algorithm.unwrap_or_default(),
            timeout_ms: raw
                .timeout_ms
                .unwrap_or(crate::dispatch::DEFAULT_PLUGIN_TIMEOUT_MS),
            plugin: Some(run),
            sync_id: None,
        })
    } else {
        for (field, present) in [
            ("operation", raw.operation.is_some()),
            ("config", raw.config.is_some()),
            ("input", raw.input.is_some()),
        ] {
            if present {
                return Err(ApiError::invalid("invalid_job").path(format!("/{field}")));
            }
        }
        Ok(Submit {
            id: raw.job_id,
            units: raw.units.unwrap_or(1),
            capability: raw.capability.unwrap_or_else(|| "probe".to_owned()),
            pool: raw.pool.unwrap_or_else(|| DEFAULT_POOL.to_owned()),
            placement: raw.placement.unwrap_or_default(),
            per_unit: raw.per_unit.unwrap_or_default(),
            priority: raw.priority.unwrap_or_default(),
            algorithm: raw.algorithm.unwrap_or_default(),
            timeout_ms: raw
                .timeout_ms
                .unwrap_or(crate::dispatch::DEFAULT_PLUGIN_TIMEOUT_MS),
            plugin: None,
            sync_id: None,
        })
    }
}

fn normalized_submit(submit: &Submit) -> Value {
    json!({
        "jobId": submit.id,
        "units": submit.units,
        "capability": submit.capability,
        "pool": submit.pool,
        "placement": submit.placement,
        "perUnit": submit.per_unit,
        "priority": submit.priority,
        "algorithm": submit.algorithm,
        "timeoutMs": submit.timeout_ms,
        "plugin": submit.plugin.as_ref().map(|run| run.plugin.clone()),
        "operation": submit.plugin.as_ref().map(|run| run.operation.clone()),
    })
}

#[derive(Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DraftSaveInput {
    #[serde(default)]
    scheduling: Scheduling,
    id: String,
    name: String,
    nodes: Vec<DraftNodeInput>,
    #[serde(default)]
    edges: Vec<DraftEdgeInput>,
    #[serde(default)]
    expected_revision: Option<u64>,
}

#[derive(Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DraftNodeInput {
    id: String,
    plugin: DraftPluginRef,
    config: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    position: Option<DraftPosition>,
}

#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct DraftPluginRef {
    id: String,
    version: String,
}

#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct DraftPosition {
    x: f64,
    y: f64,
}

#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct DraftEdgeInput {
    from: String,
    to: String,
}

fn save_draft(store: &mut Store, caller: &Caller, input: &Value) -> Result<Value, ApiError> {
    let mut params: DraftSaveInput = serde_json::from_value(input.clone())
        .map_err(|_| ApiError::invalid("invalid_input").path("/"))?;
    if !crate::config::valid_id(&params.id) {
        return Err(ApiError::invalid("invalid_draft_id").path("/id"));
    }
    if params.name.trim().is_empty() || params.name.chars().count() > 120 {
        return Err(ApiError::invalid("invalid_draft_name").path("/name"));
    }
    // Older clients omit scheduling. Keep the stored pin on update.
    // The revision is rechecked atomically in save_draft.
    if input.get("scheduling").is_none()
        && params.expected_revision.is_some_and(|r| r > 0)
        && let Some(previous) = store.draft(&params.id).map_err(ApiError::failed)?
        && let Some(policy) = previous.get("scheduling")
    {
        params.scheduling = serde_json::from_value(policy.clone())
            .map_err(|_| ApiError::invalid("invalid_input").path("/scheduling"))?;
    }
    let policy = &params.scheduling;
    if !crate::config::valid_id(&policy.pool) {
        return Err(ApiError::invalid("invalid_pool").path("/scheduling/pool"));
    }
    if !policy.placement.valid() {
        return Err(ApiError::invalid("invalid_placement").path("/scheduling/placement"));
    }
    if !policy.per_unit.valid() {
        return Err(ApiError::invalid("invalid_resources").path("/scheduling/perUnit"));
    }
    if !policy.algorithm.valid()
        || input
            .get("scheduling")
            .is_some_and(|s| s["algorithm"].get("version").is_none())
    {
        return Err(ApiError::invalid("unsupported_algorithm").path("/scheduling/algorithm"));
    }
    if !crate::dispatch::valid_plugin_timeout(policy.timeout_ms) {
        return Err(ApiError::invalid("invalid_timeout").path("/scheduling/timeoutMs"));
    }
    if params.nodes.len() > 32 {
        return Err(ApiError::invalid("too_many_nodes").path("/nodes"));
    }
    let mut node_ids = BTreeSet::new();
    for (index, node) in params.nodes.iter().enumerate() {
        let base = format!("/nodes/{index}");
        if !crate::config::valid_id(&node.id) || !node_ids.insert(node.id.as_str()) {
            return Err(ApiError::invalid("invalid_node_id").path(format!("{base}/id")));
        }
        if !valid_plugin_id(&node.plugin.id) {
            return Err(ApiError::invalid("invalid_plugin_id").path(format!("{base}/plugin/id")));
        }
        if !valid_version(&node.plugin.version) {
            return Err(ApiError::invalid("invalid_version").path(format!("{base}/plugin/version")));
        }
        if !node.config.is_object() {
            return Err(ApiError::invalid("invalid_type").path(format!("{base}/config")));
        }
        if let Some(position) = &node.position
            && (!position.x.is_finite() || !position.y.is_finite())
        {
            return Err(ApiError::invalid("invalid_position").path(format!("{base}/position")));
        }
    }
    if params.edges.len() > 64 {
        return Err(ApiError::invalid("too_many_edges").path("/edges"));
    }
    for (index, edge) in params.edges.iter().enumerate() {
        if edge.from == edge.to
            || !node_ids.contains(edge.from.as_str())
            || !node_ids.contains(edge.to.as_str())
        {
            return Err(ApiError::invalid("invalid_edge").path(format!("/edges/{index}")));
        }
    }
    let core = serde_json::to_value(json!({
        "name": params.name,
        "scheduling": params.scheduling,
        "nodes": params.nodes,
        "edges": params.edges,
    }))
    .map_err(|_| ApiError::invalid("invalid_input").path("/"))?;
    if serde_json::to_vec(&core).is_ok_and(|bytes| bytes.len() > 256 * 1024) {
        return Err(ApiError::invalid("draft_too_large").path("/nodes"));
    }
    let _ = caller;
    store
        .save_draft(&params.id, core, params.expected_revision, unix_ms())
        .map_err(|error| match error {
            "draft_conflict" => ApiError::conflict("draft_conflict"),
            "draft_not_found" => ApiError::failed("draft_not_found"),
            other => ApiError::failed(other),
        })
}

fn preview_job(runtime: &Runtime, input: &Value) -> Result<Value, ApiError> {
    let object = input
        .as_object()
        .ok_or_else(|| ApiError::invalid("invalid_type").path("/"))?;
    if object.contains_key("jobId") {
        return Err(ApiError::invalid("unknown_field").path("/jobId"));
    }
    let mut spec = input.clone();
    let operation_id = new_op_id()?;
    let preview_id = format!(
        "preview-{}",
        operation_id.strip_prefix("op_").unwrap_or(&operation_id)
    );
    spec["jobId"] = json!(preview_id);
    let submit = submit_from_input(runtime, &spec)?;
    let Some(run) = &submit.plugin else {
        return Err(ApiError::invalid("preview_requires_plugin").path("/plugin"));
    };
    if matches!(run.operation.as_str(), "snapshot" | "apply" | "rebase") {
        return Err(ApiError::invalid("unsupported_operation").path("/operation"));
    }
    if run.operation == "transform"
        && let Some(records) = run.input.get("records").and_then(Value::as_array)
        && records.len() > 100
    {
        return Err(ApiError::invalid("preview_limit_exceeded").path("/input/records"));
    }
    let response = runtime
        .execute(Command::Submit(submit))
        .map_err(|_| ApiError::failed("runtime_error"))?;
    if response["event"] == "job" {
        Ok(response)
    } else {
        let reason = response["reason"].as_str().unwrap_or("invalid_job");
        Err(job_failure(match reason {
            "job_conflict" => "job_conflict",
            "unsupported_algorithm" => "unsupported_algorithm",
            "dispatch_unavailable" => "dispatch_unavailable",
            "queue_full" => "queue_full",
            _ => "invalid_job",
        }))
    }
}

fn validate_job_request(runtime: &Runtime, input: &Value) -> Result<Value, ApiError> {
    let submit = submit_from_input(runtime, input)?;
    let mut result = runtime.validate_submit(&submit).map_err(job_failure)?;
    result["jobId"] = json!(submit.id);
    result["normalized"] = normalized_submit(&submit);
    Ok(result)
}

fn execute_read(
    runtime: &Runtime,
    store: &Store,
    caller: &Caller,
    spec: &OperationSpec,
    input: &Value,
    metrics: &ServerMetrics,
) -> Result<Value, ApiError> {
    match spec.id {
        "process.health" => {
            empty_input(input)?;
            let mut health = bounded_health(runtime.health_snapshot());
            // Expose the controller's bounded wake/timer/latency projection so
            // health probes and benchmarks can verify wake-to-processing latency
            // and idle behaviour without scraping the capabilities catalog.
            health["controller"] = metrics.controller.snapshot();
            Ok(health)
        }
        "security.status" => {
            empty_input(input)?;
            Ok(security_resource(runtime))
        }
        "plans.validate" => {
            let (_, compiled) = compile_plan_request(runtime, store, input)?;
            let mut value =
                serde_json::to_value(&compiled).map_err(|_| ApiError::failed("invalid_plan"))?;
            value["valid"] = json!(true);
            Ok(value)
        }
        "plans.diagnose" => {
            let draft_loader = |draft_id: &str| -> Result<Option<Value>, PlanError> {
                store.draft(draft_id).map_err(|_| {
                    PlanError::new(
                        "management_store_error",
                        "/draftId",
                        "cannot read the stored draft",
                    )
                })
            };
            Ok(plan::diagnose(
                input,
                &draft_loader,
                &RuntimePlugins(runtime),
            ))
        }
        "plans.shards" => plan::shard_preview(input).map_err(plan_failure),
        "jobs.queue" => {
            #[derive(Deserialize)]
            #[serde(deny_unknown_fields)]
            struct Page {
                cursor: Option<String>,
            }
            let page: Page = serde_json::from_value(input.clone())
                .map_err(|_| ApiError::invalid("invalid_input").path("/cursor"))?;
            runtime
                .scheduling_queue(parse_offset(page.cursor.as_deref())?)
                .map_err(job_failure)
        }
        "jobs.validate" => validate_job_request(runtime, input),
        "runs.status" => {
            let params: RunIdInput = serde_json::from_value(input.clone())
                .map_err(|_| ApiError::invalid("invalid_input").path("/"))?;
            if params.run_id.is_empty() || params.run_id.len() > 128 {
                return Err(ApiError::invalid("invalid_run_id").path("/runId"));
            }
            match runtime.find_run(&params.run_id) {
                Ok(Some(job)) => trace::attach(runtime, store, caller, job),
                Ok(None) => Err(ApiError::failed("run_not_found")),
                Err(reason) => Err(job_failure(reason)),
            }
        }
        "syncs.diagnose" => sync_tasks::diagnose(runtime, store, input),
        "events.search" => events_search(store, input),
        "plugins.catalog" => plugin_catalog::catalog(runtime, store, caller, input),
        "plugins.import.status" => plugin_import::status(runtime, input),
        "plugins.import.preview" => plugin_import::preview(runtime, input),
        "workbench.overview" => workbench::overview(runtime, store, caller, input),
        "alerts.list" => workbench::alerts(runtime, store, caller, input),
        _ => Err(ApiError::failed("operation_not_implemented")),
    }
}

#[allow(clippy::too_many_arguments)]
fn execute_mutation(
    runtime: &Runtime,
    store: &mut Store,
    settings: &Settings,
    base: &Path,
    caller: &Caller,
    spec: &OperationSpec,
    input: &Value,
    operation_id: &str,
    request_id: &str,
) -> Result<(Value, Option<PostAction>), ApiError> {
    match spec.id {
        "plans.publish" => {
            let (_, compiled) = compile_plan_request(runtime, &*store, input)?;
            let (mut record, created) = store
                .publish_plan(&compiled.task_id, &compiled, &caller.identity, unix_ms())
                .map_err(|_| ApiError::failed("management_store_error"))?;
            record["created"] = json!(created);
            Ok((record, None))
        }
        "jobs.submit" => {
            let submit = submit_from_input(runtime, input)?;
            let response = runtime
                .execute(Command::Submit(submit))
                .map_err(|_| ApiError::failed("runtime_error"))?;
            if response["event"] == "job" {
                Ok((response, None))
            } else {
                let reason = response["reason"].as_str().unwrap_or("invalid_job");
                Err(job_failure(match reason {
                    "job_conflict" => "job_conflict",
                    "unsupported_algorithm" => "unsupported_algorithm",
                    "snapshot_worker_required" => "snapshot_worker_required",
                    "sink_worker_required" => "sink_worker_required",
                    "dispatch_unavailable" => "dispatch_unavailable",
                    "queue_full" => "queue_full",
                    _ => "invalid_job",
                }))
            }
        }
        "jobs.cancel" => {
            let params: RunIdInput = serde_json::from_value(input.clone())
                .map_err(|_| ApiError::invalid("invalid_input").path("/"))?;
            runtime
                .cancel_run(&params.run_id)
                .map(|job| (job, None))
                .map_err(job_failure)
        }
        "jobs.preview" => preview_job(runtime, input).map(|job| (job, None)),
        "drafts.delete" => {
            #[derive(Deserialize)]
            #[serde(rename_all = "camelCase", deny_unknown_fields)]
            struct DeleteDraft {
                id: String,
                expected_revision: u64,
            }
            let args: DeleteDraft = serde_json::from_value(input.clone())
                .map_err(|_| ApiError::invalid("invalid_input"))?;
            if !crate::config::valid_id(&args.id)
                || !(1..=i64::MAX as u64).contains(&args.expected_revision)
            {
                return Err(ApiError::invalid("invalid_input"));
            }
            store
                .delete_draft(&args.id, args.expected_revision)
                .map_err(|e| match e {
                    "draft_conflict" => ApiError::conflict("draft_conflict"),
                    _ => ApiError::failed("management_store_error"),
                })?;
            Ok((json!({"id":args.id,"deleted":true}), None))
        }
        "drafts.save" => save_draft(store, caller, input).map(|draft| (draft, None)),
        "plugins.install" => {
            let params: PluginInstallInput = serde_json::from_value(input.clone())
                .map_err(|_| ApiError::invalid("invalid_input").path("/"))?;
            let (record, created, revision) = runtime
                .install_plugin(Path::new(&params.path))
                .map_err(ApiError::from_plugin)?;
            Ok((
                json!({
                    "created": created,
                    "revision": revision,
                    "plugin": plugin_summary(&record),
                    "form": record.form,
                }),
                None,
            ))
        }
        "plugins.enable" | "plugins.disable" => {
            let params: PluginToggleInput = serde_json::from_value(input.clone())
                .map_err(|_| ApiError::invalid("invalid_input").path("/"))?;
            let enabled = spec.id == "plugins.enable";
            let (record, revision) = runtime
                .set_plugin_enabled(&params.id, &params.version, enabled)
                .map_err(ApiError::from_plugin)?;
            let mut result = plugin_summary(&record);
            result["revision"] = json!(revision);
            Ok((result, None))
        }
        "plugins.import.begin" => {
            plugin_import::begin(runtime, caller, input).map(|value| (value, None))
        }
        "plugins.import.chunk" => plugin_import::chunk(runtime, input).map(|value| (value, None)),
        "plugins.import.commit" => plugin_import::commit(runtime, input).map(|value| (value, None)),
        "plugins.import.abort" => plugin_import::abort(runtime, input).map(|value| (value, None)),
        "plugins.uninstall" => {
            plugin_import::uninstall(runtime, store, caller, input).map(|value| (value, None))
        }
        "plugins.switch" => plugin_import::switch(runtime, input).map(|value| (value, None)),
        "process.reload" => {
            empty_input(input)?;
            if runtime.request_reload() {
                Ok((json!({"reloadScheduled": true}), None))
            } else {
                Err(if runtime.role != Role::Worker {
                    ApiError::unavailable("coordinator_only").retryable(false)
                } else {
                    ApiError::unavailable("control_unavailable").retryable(false)
                })
            }
        }
        "process.shutdown" => {
            empty_input(input)?;
            Ok((
                json!({"shutdownScheduled": true}),
                Some(PostAction::Shutdown),
            ))
        }
        "checkpoints.open" => checkpoint_open(store, input),
        "checkpoints.start" => {
            let params: CheckpointStartInput = parse_checkpoint_input(input)?;
            let connector = checkpoint_connector_mut(store)?;
            let value = connector
                .start_checkpoint(&params.run_id, params.generation, unix_ms())
                .map_err(checkpoint_failure)?;
            Ok((value, None))
        }
        "checkpoints.snapshot" => {
            let params: CheckpointSnapshotInput = parse_checkpoint_input(input)?;
            let connector = checkpoint_connector_mut(store)?;
            let (value, _) = connector
                .upload_snapshot(
                    SnapshotUpload {
                        run_id: params.run_id,
                        generation: params.generation,
                        checkpoint_id: params.checkpoint_id,
                        participant_id: params.participant_id,
                        state: params.state,
                    },
                    unix_ms(),
                )
                .map_err(checkpoint_failure)?;
            Ok((value, None))
        }
        "checkpoints.prepare" => checkpoint_prepare(store, input).map(|value| (value, None)),
        "checkpoints.resolve" => {
            let params: CheckpointCheckpointInput = parse_checkpoint_input(input)?;
            let connector = checkpoint_connector_mut(store)?;
            let (value, _) = connector
                .resolve_checkpoint(
                    &params.run_id,
                    params.generation,
                    params.checkpoint_id,
                    unix_ms(),
                )
                .map_err(checkpoint_failure)?;
            Ok((value, None))
        }
        "checkpoints.recover" => {
            let params: CheckpointRecoverInput = parse_checkpoint_input(input)?;
            let connector = checkpoint_connector_mut(store)?;
            let value = connector
                .recover(&params.run_id, unix_ms())
                .map_err(checkpoint_failure)?;
            Ok((value, None))
        }
        "checkpoints.migrate" => {
            let params: CheckpointMigrateInput = parse_checkpoint_input(input)?;
            let from = compiled_plan_record(
                store,
                &params.migration.from_plan_id,
                "/migration/fromPlanId",
            )?;
            let to =
                compiled_plan_record(store, &params.migration.to_plan_id, "/migration/toPlanId")?;
            params
                .migration
                .check(&from, &to)
                .map_err(checkpoint_failure)?;
            let connector = checkpoint_connector_mut(store)?;
            let value = connector
                .migrate(&params.run_id, &params.migration, &from, &to, unix_ms())
                .map_err(checkpoint_failure)?;
            Ok((value, None))
        }
        "checkpoints.ackOutput" => {
            let params: CheckpointAckInput = parse_checkpoint_input(input)?;
            let connector = checkpoint_connector_mut(store)?;
            let value = connector
                .ack_output(
                    &params.run_id,
                    params.generation,
                    &params.handle_id,
                    &params.outcome,
                    unix_ms(),
                )
                .map_err(checkpoint_failure)?;
            Ok((value, None))
        }
        "syncs.save" => {
            sync_tasks::save(runtime, store, &caller.identity, input).map(|value| (value, None))
        }
        "syncs.test" => {
            sync_tasks::test_connections(runtime, store, input).map(|value| (value, None))
        }
        "syncs.start" => sync_tasks::start(runtime, store, input).map(|value| (value, None)),
        "syncs.pause" => sync_tasks::pause(runtime, store, input).map(|value| (value, None)),
        "syncs.resume" => sync_tasks::resume(runtime, store, input).map(|value| (value, None)),
        "syncs.stop" | "syncs.delete" | "syncs.takeover" => {
            sync_tasks::retirement::change(runtime, store, spec.id, input, false)
                .map(|value| (value, None))
        }
        "syncs.calibrate" => sync_tasks::calibrate(runtime, store, &caller.identity, input)
            .map(|value| (value, None)),
        "connections.save" => connections::save(runtime, store, settings, base, caller, input)
            .map(|value| (value, None)),
        "connections.test" => connections::test_connection(runtime, store, settings, caller, input)
            .map(|value| (value, None)),
        "connections.rotate" => connections::rotate(runtime, store, settings, base, caller, input)
            .map(|value| (value, None)),
        "connections.delete" => {
            connections::delete(store, settings, base, input).map(|value| (value, None))
        }
        "nodes.drain" | "nodes.resume" => {
            let action = if spec.id == "nodes.drain" {
                "drain"
            } else {
                "resume"
            };
            maintenance::change(
                runtime,
                store,
                caller,
                action,
                input,
                request_id,
                operation_id,
            )
            .map(|value| (value, None))
        }
        _ => Err(ApiError::failed("operation_not_implemented")),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CheckpointParticipantInput {
    id: String,
    kind: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CheckpointOpenInput {
    run_id: String,
    plan_id: String,
    participants: Vec<CheckpointParticipantInput>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CheckpointStartInput {
    run_id: String,
    generation: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CheckpointSnapshotInput {
    run_id: String,
    generation: u64,
    checkpoint_id: u64,
    participant_id: String,
    state: Value,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CheckpointCheckpointInput {
    run_id: String,
    generation: u64,
    checkpoint_id: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CheckpointPrepareInput {
    run_id: String,
    generation: u64,
    checkpoint_id: u64,
    participant_id: String,
    #[serde(default)]
    position: Option<Value>,
    #[serde(default)]
    snapshot_digest: Option<String>,
    #[serde(default)]
    output_handle: Option<Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CheckpointRecoverInput {
    run_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CheckpointMigrateInput {
    run_id: String,
    migration: crate::plan::checkpoint::Migration,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CheckpointAckInput {
    run_id: String,
    generation: u64,
    handle_id: String,
    outcome: String,
}

fn parse_checkpoint_input<T: serde::de::DeserializeOwned>(input: &Value) -> Result<T, ApiError> {
    serde_json::from_value(input.clone()).map_err(|_| ApiError::invalid("invalid_input").path("/"))
}

fn checkpoint_connector_mut(
    store: &mut Store,
) -> Result<&mut crate::plan::checkpoint::CheckpointCoordinator, ApiError> {
    store
        .checkpoints_mut()
        .ok_or_else(|| ApiError::unavailable("checkpoints_unavailable").retryable(false))
}

/// Rebuild the immutable compiled plan from a published task version. The
/// stored record adds presentation fields (planId, version, publication
/// metadata) around the exact `CompiledPlan` document.
fn compiled_plan_record(
    store: &Store,
    plan_id: &str,
    pointer: &str,
) -> Result<CompiledPlan, ApiError> {
    let mut record = store
        .plan(plan_id)
        .map_err(|_| ApiError::failed("management_store_error"))?
        .ok_or_else(|| ApiError::failed("plan_not_found").path(pointer))?;
    // Never trust aliases: a non-canonical or foreign planId must not resolve
    // to a record that names a different immutable version.
    if record["planId"].as_str() != Some(plan_id) {
        return Err(ApiError::failed("invalid_plan_record").path(pointer));
    }
    if let Some(object) = record.as_object_mut() {
        for key in [
            "planId",
            "version",
            "publishedAtMs",
            "publishedBy",
            "created",
        ] {
            object.remove(key);
        }
    }
    serde_json::from_value(record).map_err(|_| ApiError::failed("invalid_plan_record"))
}

fn checkpoint_open(
    store: &mut Store,
    input: &Value,
) -> Result<(Value, Option<PostAction>), ApiError> {
    let params: CheckpointOpenInput = parse_checkpoint_input(input)?;
    if params.participants.len() > MAX_CHECKPOINT_PARTICIPANTS {
        return Err(ApiError::invalid("invalid_participants").path("/participants"));
    }
    let plan = store
        .plan(&params.plan_id)
        .map_err(|_| ApiError::failed("management_store_error"))?
        .ok_or_else(|| ApiError::failed("plan_not_found").path("/planId"))?;
    let field = |name: &str| -> Result<String, ApiError> {
        plan.get(name)
            .and_then(Value::as_str)
            .map(str::to_owned)
            .ok_or_else(|| ApiError::failed("invalid_plan_record"))
    };
    let task_id = field("taskId")?;
    let plan_digest = field("digest")?;
    let state_identity = field("stateIdentity")?;
    let state_encoding = field("stateEncoding")?;
    let sharding: crate::plan::key::ShardingSpec =
        serde_json::from_value(plan.get("sharding").cloned().unwrap_or(Value::Null))
            .map_err(|_| ApiError::failed("invalid_plan_record"))?;
    let mut participants = Vec::with_capacity(params.participants.len());
    for (index, participant) in params.participants.iter().enumerate() {
        let kind = match participant.kind.as_str() {
            "source" => ParticipantKind::Source,
            "operator" => ParticipantKind::Operator,
            "sink" => ParticipantKind::Sink,
            _ => {
                return Err(ApiError::invalid("invalid_participant_kind")
                    .path(format!("/participants/{index}/kind")));
            }
        };
        participants.push(Participant {
            id: participant.id.clone(),
            kind,
        });
    }
    let connector = checkpoint_connector_mut(store)?;
    let (mut value, created) = connector
        .open_run(
            crate::plan::checkpoint::OpenRun {
                run_id: params.run_id,
                task_id,
                plan_id: params.plan_id,
                plan_digest,
                state_identity,
                state_encoding,
                sharding,
                participants,
            },
            unix_ms(),
        )
        .map_err(checkpoint_failure)?;
    value["created"] = json!(created);
    Ok((value, None))
}

fn checkpoint_prepare(store: &mut Store, input: &Value) -> Result<Value, ApiError> {
    let params: CheckpointPrepareInput = parse_checkpoint_input(input)?;
    let kind = {
        let connector = store
            .checkpoints()
            .ok_or_else(|| ApiError::unavailable("checkpoints_unavailable").retryable(false))?;
        let run = connector
            .run_detail(&params.run_id)
            .map_err(checkpoint_failure)?;
        let found = run["participants"]
            .as_array()
            .and_then(|participants| {
                participants.iter().find(|participant| {
                    participant["id"].as_str() == Some(params.participant_id.as_str())
                })
            })
            .and_then(|participant| participant["kind"].as_str())
            .map(str::to_owned);
        found.ok_or_else(|| ApiError::invalid("unknown_participant").path("/participantId"))?
    };
    let now_ms = unix_ms();
    let connector = checkpoint_connector_mut(store)?;
    match kind.as_str() {
        "source" => {
            if params.snapshot_digest.is_some() || params.output_handle.is_some() {
                return Err(ApiError::invalid("invalid_input").path("/"));
            }
            let position = params
                .position
                .ok_or_else(|| ApiError::invalid("required_field").path("/position"))?;
            connector
                .prepare_source(
                    &params.run_id,
                    params.generation,
                    params.checkpoint_id,
                    &params.participant_id,
                    position,
                    now_ms,
                )
                .map_err(checkpoint_failure)
        }
        "operator" => {
            if params.position.is_some() || params.output_handle.is_some() {
                return Err(ApiError::invalid("invalid_input").path("/"));
            }
            let digest = params
                .snapshot_digest
                .ok_or_else(|| ApiError::invalid("required_field").path("/snapshotDigest"))?;
            connector
                .prepare_operator(
                    &params.run_id,
                    params.generation,
                    params.checkpoint_id,
                    &params.participant_id,
                    &digest,
                    now_ms,
                )
                .map_err(checkpoint_failure)
        }
        "sink" => {
            if params.position.is_some() || params.snapshot_digest.is_some() {
                return Err(ApiError::invalid("invalid_input").path("/"));
            }
            let handle = params
                .output_handle
                .ok_or_else(|| ApiError::invalid("required_field").path("/outputHandle"))?;
            connector
                .prepare_sink(
                    &params.run_id,
                    params.generation,
                    params.checkpoint_id,
                    &params.participant_id,
                    handle,
                    now_ms,
                )
                .map_err(checkpoint_failure)
        }
        _ => Err(ApiError::failed("invalid_participant_kind")),
    }
}

fn preview_operation(
    runtime: &Runtime,
    store: &Store,
    settings: &Settings,
    spec: &OperationSpec,
    input: &Value,
) -> Result<Value, ApiError> {
    match spec.id {
        "plans.publish" => {
            let (_, compiled) = compile_plan_request(runtime, store, input)?;
            let latest = store
                .latest_plan(&compiled.task_id)
                .map_err(|_| ApiError::failed("management_store_error"))?;
            let (existing, plan_id, version) = match latest {
                Some((version, digest, record)) if digest == compiled.digest => (
                    true,
                    record["planId"].as_str().unwrap_or_default().to_owned(),
                    version,
                ),
                Some((version, _, _)) => (
                    false,
                    format!("{}@{}", compiled.task_id, version + 1),
                    version + 1,
                ),
                None => (false, format!("{}@1", compiled.task_id), 1),
            };
            Ok(json!({
                "existing": existing,
                "planId": plan_id,
                "version": version,
                "plan": compiled,
            }))
        }
        "jobs.submit" => validate_job_request(runtime, input),
        "jobs.cancel" => {
            let params: RunIdInput = serde_json::from_value(input.clone())
                .map_err(|_| ApiError::invalid("invalid_input").path("/"))?;
            match runtime.find_run(&params.run_id) {
                Ok(Some(job)) => Ok(
                    json!({"runId": params.run_id, "state": job["state"], "assignments": job["assignments"]}),
                ),
                Ok(None) => Err(ApiError::failed("run_not_found")),
                Err(reason) => Err(job_failure(reason)),
            }
        }
        "plugins.install" => {
            let params: PluginInstallInput = serde_json::from_value(input.clone())
                .map_err(|_| ApiError::invalid("invalid_input").path("/"))?;
            if !runtime.has_plugins() {
                return Err(ApiError::unavailable("plugins_unavailable").retryable(false));
            }
            let package = Package::load(Path::new(&params.path)).map_err(ApiError::from_plugin)?;
            let manifest = &package.manifest;
            let kind = manifest.kind.as_str();
            let placement = if kind == "source" {
                "connections"
            } else {
                "operators"
            };
            let existing = runtime
                .plugin_record(&manifest.id, &manifest.version)
                .map_err(ApiError::from_plugin)?
                .1;
            let created = match &existing {
                Some(record) => {
                    if record.artifact.digest != package.digest
                        || record.manifest != package.manifest
                        || record.form != package.form
                    {
                        return Err(ApiError::conflict("version_conflict"));
                    }
                    false
                }
                None => true,
            };
            let summary = if let Some(record) = existing {
                plugin_summary(&record)
            } else {
                json!({
                    "id": manifest.id,
                    "name": manifest.name,
                    "version": manifest.version,
                    "type": kind,
                    "category": manifest.category,
                    "description": manifest.description,
                    "digest": package.digest,
                    "sdkVersion": manifest.sdk_version,
                    "permissions": manifest.permissions,
                    "placement": placement,
                    "enabled": true,
                    "installedAtMs": unix_ms(),
                })
            };
            Ok(json!({
                "created": created,
                "plugin": summary,
                "form": package.form,
            }))
        }
        "plugins.enable" | "plugins.disable" => {
            let params: PluginToggleInput = serde_json::from_value(input.clone())
                .map_err(|_| ApiError::invalid("invalid_input").path("/"))?;
            let (_, record) = runtime
                .plugin_record(&params.id, &params.version)
                .map_err(ApiError::from_plugin)?;
            let record = record
                .ok_or_else(|| ApiError::from_plugin(PluginError::new("plugin_not_found")))?;
            let enabled = spec.id == "plugins.enable";
            Ok(json!({"plugin": plugin_summary(&record), "enabled": enabled}))
        }
        "process.reload" => {
            empty_input(input)?;
            Ok(json!({"reloadScheduled": true}))
        }
        "process.shutdown" => {
            empty_input(input)?;
            Ok(json!({
                "process": {"id": runtime.node_id, "role": role_name(runtime.role)},
                "impact": "Stops the current process; its management API becomes unavailable and workers reconnect or leases expire according to existing recovery rules.",
                "reversible": false,
            }))
        }
        "syncs.calibrate" => sync_tasks::calibration_preview(runtime, store, input),
        "syncs.stop" | "syncs.delete" | "syncs.takeover" => {
            sync_tasks::retirement::change(runtime, store, spec.id, input, true)
        }
        "connections.rotate" => connections::preview_rotate(store, settings, input),
        "connections.delete" => connections::preview_delete(store, input),
        "nodes.drain" => maintenance::preview(runtime, store, "drain", input),
        "nodes.resume" => maintenance::preview(runtime, store, "resume", input),
        _ => Err(ApiError::invalid("dry_run_not_supported")),
    }
}

#[cfg(test)]
mod deadline_tests {
    use super::*;

    #[test]
    fn large_catalog_pages_advance_without_skipping_nodes() {
        let data = (0..12)
            .map(|i| json!({"id":i,"payload":"a".repeat(78000)}))
            .collect::<Vec<_>>();
        let (a, cursor) = page_items(data.clone(), 0, 12);
        let pos = cursor.unwrap().parse().unwrap();
        assert_eq!(pos, a.len());
        assert!(serde_json::to_vec(&a).unwrap().len() < MAX_RESPONSE_BYTES);
        let (b, cursor) = page_items(data.clone(), pos, 12);
        assert_eq!(cursor, None);
        assert_eq!([a, b].concat(), data);
        let health = json!({"workers":{"a":{"resources":{"plugins":vec![0;769]}}}});
        let summary = bounded_health(health);
        let r = &summary["workers"]["a"]["resources"];
        assert_eq!(r["pluginCount"], 769);
        assert_eq!(r["pluginsOmitted"], true);
    }

    #[test]
    fn credentials_separate_authorization_and_replay() {
        let mut entries = vec![TokenEntry {
            identity: "audit".into(),
            role: CallerRole::Viewer,
            tokens: vec!["old".into(), "new".into()],
        }];
        let previous = authenticate(&entries, "old", true).unwrap();
        let current = authenticate(&entries, "new", true).unwrap();
        assert!(!current.readable("job"));
        assert!(current.readable("security"));
        assert_ne!(
            previous.fingerprint("op", &json!({})),
            current.fingerprint("op", &json!({}))
        );
        entries.push(TokenEntry {
            identity: "operator".into(),
            role: CallerRole::Admin,
            tokens: vec!["new".into()],
        });
        assert!(authenticate(&entries, "new", true).is_none());
        assert!(authenticate(&entries, "unknown", true).is_none());
    }

    #[test]
    fn read_progress_cannot_renew_a_write_or_flush_deadline() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        client.write_all(b"ab").unwrap();
        let mut job = Job {
            stream: listener.accept().unwrap().0,
            deadline: Instant::now() + Duration::from_secs(1),
        };
        job.read_exact(&mut [0]).unwrap();
        job.write_all(b"first").unwrap();
        job.flush().unwrap();
        // Advance past the budget while both directions are still ready.
        job.deadline = Instant::now();
        for error in [
            job.read(&mut [0]).unwrap_err(),
            job.write(b"second").unwrap_err(),
            job.flush().unwrap_err(),
        ] {
            assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
        }
    }
}
