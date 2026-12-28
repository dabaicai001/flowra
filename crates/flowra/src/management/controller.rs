//! Dedicated managed-sync controller loop (P08).
//!
//! The controller owns its own `Store` connection and runs on a named thread,
//! independent of the management API accept loop and worker pool. API handlers
//! only persist state and coalesce a non-blocking wakeup on a capacity-one
//! channel; all managed-sync transitions and job submissions happen here.
//!
//! The loop is intentionally small and bounded: one tick at a time, no
//! unbounded queue, no store lock shared with API handlers, and a stop check
//! between records so shutdown does not start new work.

use super::settings::Settings;
use super::store::Store;
use crate::runtime::{Runtime, unix_ms};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

#[derive(Default)]
pub(crate) struct ControllerMetrics {
    running: AtomicBool,
    ticks: AtomicU64,
    errors: AtomicU64,
    last_tick_at_ms: AtomicU64,
    last_tick_duration_us: AtomicU64,
    max_tick_duration_us: AtomicU64,
    scan_us: AtomicU64,
    scan_errors: AtomicU64,
    scan_failed: AtomicBool,
}

impl ControllerMetrics {
    pub(super) fn scan(&self, duration: Duration, failed: bool) {
        self.scan_failed.store(failed, Ordering::Relaxed);
        self.scan_us.store(
            duration.as_micros().min(u64::MAX as u128) as u64,
            Ordering::Relaxed,
        );
        if failed {
            self.scan_errors.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn running(&self) -> bool {
        self.running.load(Ordering::Acquire)
    }

    pub(crate) fn snapshot(&self) -> Value {
        json!({
            "running": self.running(),
            "ticks": self.ticks.load(Ordering::Relaxed),
            "scanUs": self.scan_us.load(Ordering::Relaxed),
            "scanErrors": self.scan_errors.load(Ordering::Relaxed),
            "scanFailed": self.scan_failed.load(Ordering::Relaxed),
            "errors": self.errors.load(Ordering::Relaxed),
            "lastTickAtMs": self.last_tick_at_ms.load(Ordering::Relaxed),
            "lastTickDurationMs": self.last_tick_duration_us.load(Ordering::Relaxed) as f64 / 1000.0,
            "maxTickDurationMs": self.max_tick_duration_us.load(Ordering::Relaxed) as f64 / 1000.0,
        })
    }

    fn observe(&self, duration: Duration, failed: bool) {
        self.ticks.fetch_add(1, Ordering::Relaxed);
        if failed {
            self.errors.fetch_add(1, Ordering::Relaxed);
        }
        let micros = duration.as_micros().min(u64::MAX as u128) as u64;
        self.last_tick_at_ms.store(unix_ms(), Ordering::Relaxed);
        self.last_tick_duration_us.store(micros, Ordering::Relaxed);
        let previous = self.max_tick_duration_us.load(Ordering::Relaxed);
        if micros > previous {
            self.max_tick_duration_us.store(micros, Ordering::Relaxed);
        }
    }
}

pub(crate) struct Controller {
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl Controller {
    /// Spawn the independent control loop. `wake` is capacity one and only
    /// coalesces an immediate round after an API mutation or persisted start;
    /// the periodic interval still advances polling even when nobody calls.
    pub(crate) fn spawn(
        runtime: Arc<Runtime>,
        store: Store,
        settings: &Settings,
        wake: mpsc::Receiver<()>,
        metrics: Arc<super::server::ServerMetrics>,
    ) -> Result<Self, String> {
        let stop = Arc::new(AtomicBool::new(false));
        let thread_stop = stop.clone();
        let interval = Duration::from_millis(settings.sync_tick_ms);
        let thread = thread::Builder::new()
            .name("sync-controller".into())
            .spawn(move || run(runtime, store, wake, interval, thread_stop, metrics))
            .map_err(|_| "cannot start sync controller".to_owned())?;
        Ok(Self {
            stop,
            thread: Some(thread),
        })
    }
}

impl Drop for Controller {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn run(
    runtime: Arc<Runtime>,
    mut store: Store,
    wake: mpsc::Receiver<()>,
    interval: Duration,
    stop: Arc<AtomicBool>,
    metrics: Arc<super::server::ServerMetrics>,
) {
    metrics.controller.running.store(true, Ordering::Release);
    let mut next = Instant::now() + interval;
    while !stop.load(Ordering::Acquire) {
        let now = Instant::now();
        if next > now {
            match wake.recv_timeout(next - now) {
                Ok(()) => {
                    // Coalesce an API burst into one round. The channel has
                    // capacity one, so this loop drains at most one extra wake.
                    let _ = wake.try_recv();
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }
        } else {
            let _ = wake.try_recv();
        }
        if stop.load(Ordering::Acquire) {
            break;
        }
        let started = Instant::now();
        let result = super::sync::tick_until(&runtime, &mut store, &stop, &metrics.controller);
        let elapsed = started.elapsed();
        metrics.controller.observe(elapsed, result.is_err());
        next = Instant::now() + interval;
    }
    metrics.controller.running.store(false, Ordering::Release);
}
