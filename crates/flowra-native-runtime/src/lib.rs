//! Host runtime for resident Rust native plugins.
//!
//! One [`NativeSession`] owns one OS process attached to one OS isolation
//! domain. The caller sends requests over a bounded, length-prefixed JSON
//! protocol; the process stays alive between calls so Rust connectors can
//! reuse connection pools, prepared statements and buffers. The session is
//! fail-closed: if OS quotas cannot be attached, no request is sent.

use flowra_native_sdk::{
    API_VERSION, FRAME_HEADER_BYTES, MAX_FRAME_BYTES, NativeRequest, NativeResponse,
};
use flowra_plugin_sdk::PluginError;
use flowra_resource::{IsolationKind, ResourceError, ResourceGuard, ResourceLimits};
use serde_json::Value;
use std::ffi::OsString;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};

pub use flowra_resource::{DiskLimit, ResourceLimits as NativeResourceLimits};

/// Quota and wall-clock deadline applied to one native plugin session.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NativeLimits {
    pub cpu_millis: u32,
    pub memory_mib: u64,
    pub timeout: Duration,
    pub disk: Option<DiskLimit>,
}

impl NativeLimits {
    pub fn new(cpu_millis: u32, memory_mib: u64, timeout: Duration) -> Result<Self, PluginError> {
        if cpu_millis == 0 || memory_mib == 0 || timeout.is_zero() {
            return Err(PluginError::new("invalid_resource_limits"));
        }
        Ok(Self {
            cpu_millis,
            memory_mib,
            timeout,
            disk: None,
        })
    }

    /// Probe real kernel controllers before advertising an allocation.
    /// Preparing a command does not launch an executable.
    pub fn check_isolation(self) -> Result<(), PluginError> {
        let mut probe = std::process::Command::new("unused");
        ResourceGuard::prepare(&mut probe, self.resource_limits()).map_err(resource_error)?;
        Ok(())
    }

    pub fn resource_limits(self) -> ResourceLimits {
        ResourceLimits {
            cpu_millis: self.cpu_millis,
            memory_mib: self.memory_mib,
            disk: self.disk,
        }
    }
}

impl Default for NativeLimits {
    fn default() -> Self {
        Self {
            cpu_millis: 1000,
            memory_mib: 1024,
            timeout: Duration::from_secs(60),
            disk: None,
        }
    }
}

/// A live resident Rust plugin process.
pub struct NativeSession {
    child: Child,
    stdin: ChildStdin,
    stdout: ChildStdout,
    guard: ResourceGuard,
    kind: IsolationKind,
    next_id: u64,
    calls: u64,
    peak_frame_bytes: usize,
    alive: bool,
    pending: bool,
    limits: NativeLimits,
}

fn resource_error(error: ResourceError) -> PluginError {
    PluginError::new(error.to_string())
}

fn transport_error(error: std::io::Error) -> PluginError {
    let _ = error;
    PluginError::new("native_process_failed")
}

async fn write_frame_async<W: AsyncWrite + Unpin>(
    writer: &mut W,
    payload: &[u8],
) -> Result<(), PluginError> {
    if payload.is_empty() {
        return Err(PluginError::new("empty_frame"));
    }
    if payload.len() > MAX_FRAME_BYTES {
        return Err(PluginError::new("request_too_large"));
    }
    writer
        .write_all(&(payload.len() as u32).to_be_bytes())
        .await
        .map_err(transport_error)?;
    writer.write_all(payload).await.map_err(transport_error)?;
    writer.flush().await.map_err(transport_error)
}

async fn read_frame_async<R: AsyncRead + Unpin>(
    reader: &mut R,
) -> Result<Option<Vec<u8>>, PluginError> {
    let mut header = [0_u8; FRAME_HEADER_BYTES];
    let mut filled = 0;
    while filled < header.len() {
        match reader.read(&mut header[filled..]).await {
            Ok(0) if filled == 0 => return Ok(None),
            Ok(0) => return Err(PluginError::new("native_process_failed")),
            Ok(count) => filled += count,
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => return Err(PluginError::new("native_process_failed")),
        }
    }
    let length = u32::from_be_bytes(header) as usize;
    if length == 0 {
        return Err(PluginError::new("invalid_response"));
    }
    if length > MAX_FRAME_BYTES {
        return Err(PluginError::new("response_too_large"));
    }
    let mut payload = vec![0_u8; length];
    reader
        .read_exact(&mut payload)
        .await
        .map_err(|_| PluginError::new("native_process_failed"))?;
    Ok(Some(payload))
}

impl NativeSession {
    /// Spawn a plugin executable and attach OS resource quotas before exposing
    /// the session to any caller. No plugin code receives user input until the
    /// isolation guard is active.
    pub async fn spawn(path: &Path, limits: NativeLimits) -> Result<Self, PluginError> {
        Self::spawn_with_env(path, limits, &[]).await
    }

    /// Spawn with an explicit, host-selected environment allowlist. Values
    /// are never inherited from the Worker; callers pass only non-secret
    /// references already validated for this connector (for example a
    /// Worker-private profile file path and vault file paths). Secrets stay
    /// in the encrypted vault and are opened by the connector itself.
    pub async fn spawn_with_env(
        path: &Path,
        limits: NativeLimits,
        environment: &[(String, OsString)],
    ) -> Result<Self, PluginError> {
        if limits.cpu_millis == 0 || limits.memory_mib == 0 || limits.timeout.is_zero() {
            return Err(PluginError::new("invalid_resource_limits"));
        }
        if !path.is_file() {
            return Err(PluginError::new("missing_artifact"));
        }
        let mut command = Command::new(path);
        command
            .env_clear()
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        #[cfg(windows)]
        if let Some(root) = std::env::var_os("SystemRoot") {
            command.env("SystemRoot", root);
        }
        for (name, value) in environment {
            command.env(name, value);
        }
        let guard = ResourceGuard::prepare(command.as_std_mut(), limits.resource_limits())
            .map_err(resource_error)?;
        let mut child = command
            .spawn()
            .map_err(|_| PluginError::new("native_process_failed"))?;
        let pid = match child.id() {
            Some(pid) => pid,
            None => {
                let _ = child.start_kill();
                return Err(PluginError::new("native_process_failed"));
            }
        };
        if let Err(error) = guard.activate(pid) {
            let _ = child.kill().await;
            return Err(resource_error(error));
        }
        let kind = guard.kind();
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| PluginError::new("native_process_failed"))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| PluginError::new("native_process_failed"))?;
        Ok(Self {
            child,
            stdin,
            stdout,
            guard,
            kind,
            next_id: 1,
            calls: 0,
            peak_frame_bytes: 0,
            alive: true,
            pending: false,
            limits,
        })
    }

    pub fn pid(&self) -> Option<u32> {
        self.child.id()
    }

    pub fn isolation_kind(&self) -> IsolationKind {
        self.kind
    }

    pub fn limits(&self) -> NativeLimits {
        self.limits
    }

    pub fn is_alive(&self) -> bool {
        self.alive
    }

    /// Serialized size including the four-byte header. Sessions allow one
    /// outstanding exchange; this does not measure OS pipe allocation.
    pub fn peak_frame_bytes(&self) -> usize {
        self.peak_frame_bytes
    }

    pub fn calls(&self) -> u64 {
        self.calls
    }

    pub fn cpu_micros(&self) -> Option<u64> {
        self.guard.cpu_micros()
    }
    pub fn peak_memory_bytes(&self) -> Option<u64> {
        self.guard.peak_memory_bytes()
    }

    /// Terminate this session and wait for the direct child to exit. The
    /// whole job/process group is killed through the OS guard first.
    pub async fn shutdown(mut self) {
        self.terminate().await;
    }

    async fn terminate(&mut self) {
        if !self.alive {
            return;
        }
        self.alive = false;
        self.guard.terminate();
        let _ = self.child.start_kill();
        let _ = self.child.wait().await;
    }

    /// Send one request and wait for its bounded response.
    ///
    /// Requests are strictly sequential per session: at most one frame is in
    /// flight, preventing unbounded queueing when a plugin is slower than the
    /// caller. The pipe itself provides backpressure; oversized frames are
    /// rejected before allocation or transmission.
    pub async fn call(
        &mut self,
        operation: &str,
        config: Value,
        input: Value,
    ) -> Result<Value, PluginError> {
        if self.pending && self.alive {
            self.terminate().await;
            return Err(PluginError::new("native_interrupted"));
        }
        if !self.alive {
            return Err(PluginError::new("native_process_failed"));
        }
        let id = self.next_id;
        self.next_id = self.next_id.wrapping_add(1).max(1);
        let request = NativeRequest {
            api_version: API_VERSION.into(),
            id,
            operation: operation.to_owned(),
            config,
            input,
        };
        let payload =
            serde_json::to_vec(&request).map_err(|_| PluginError::new("invalid_request"))?;
        if payload.len() > MAX_FRAME_BYTES {
            return Err(PluginError::new("request_too_large"));
        }
        self.pending = true;
        let timeout = self.limits.timeout;
        // Job Object CPU caps are scheduled in cycles. Account for the
        // group's measured CPU time as well, so successive batches cannot
        // accumulate short-window overshoot. Include pacing in the deadline.
        let exchange = async {
            let begin = tokio::time::Instant::now();
            let cpu_start = self
                .guard
                .cpu_micros()
                .ok_or_else(|| PluginError::new("isolation_accounting_failed"))?;
            write_frame_async(&mut self.stdin, &payload).await?;
            let frame = read_frame_async(&mut self.stdout).await?;
            if frame.is_some() {
                let used = self
                    .guard
                    .cpu_micros()
                    .and_then(|end| end.checked_sub(cpu_start))
                    .ok_or_else(|| PluginError::new("isolation_accounting_failed"))?;
                let micros = used.saturating_mul(1000) / u64::from(self.limits.cpu_millis);
                let budget = Duration::from_micros(micros);
                if budget > begin.elapsed() {
                    tokio::time::sleep_until(begin + budget).await;
                }
            }
            Ok(frame)
        };
        let response = match tokio::time::timeout(timeout, exchange).await {
            Ok(Ok(Some(bytes))) => bytes,
            Ok(Ok(None)) => {
                self.terminate().await;
                return Err(PluginError::new("native_process_failed"));
            }
            Ok(Err(error)) => {
                self.terminate().await;
                return Err(error);
            }
            Err(_) => {
                self.terminate().await;
                return Err(PluginError::new("native_timeout"));
            }
        };
        self.pending = false;
        self.peak_frame_bytes = self
            .peak_frame_bytes
            .max(FRAME_HEADER_BYTES + payload.len().max(response.len()));
        self.calls += 1;
        let Ok(response) = serde_json::from_slice::<NativeResponse>(&response) else {
            self.terminate().await;
            return Err(PluginError::new("invalid_response"));
        };
        if response.id != id || response.api_version != API_VERSION {
            self.terminate().await;
            return Err(PluginError::new("invalid_response"));
        }
        match (response.ok, response.result, response.error) {
            (true, Some(result), None) => Ok(result),
            (false, None, Some(error)) => Err(error),
            _ => {
                self.terminate().await;
                Err(PluginError::new("invalid_response"))
            }
        }
    }
}

impl Drop for NativeSession {
    fn drop(&mut self) {
        if self.alive {
            self.alive = false;
            self.guard.terminate();
            let _ = self.child.start_kill();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn limits_validate_and_expose_resource_amounts() {
        assert_eq!(
            NativeLimits::new(0, 64, Duration::from_secs(1))
                .unwrap_err()
                .code,
            "invalid_resource_limits"
        );
        assert_eq!(
            NativeLimits::new(100, 0, Duration::from_secs(1))
                .unwrap_err()
                .code,
            "invalid_resource_limits"
        );
        assert_eq!(
            NativeLimits::new(100, 64, Duration::ZERO).unwrap_err().code,
            "invalid_resource_limits"
        );
        let limits = NativeLimits::new(250, 128, Duration::from_millis(500)).unwrap();
        assert_eq!(limits.resource_limits().cpu_millis, 250);
        assert_eq!(limits.resource_limits().memory_mib, 128);
        assert_eq!(limits.timeout, Duration::from_millis(500));
    }
}
