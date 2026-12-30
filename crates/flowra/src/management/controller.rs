//! Dedicated managed-sync controller loop (P08, T20-A).
//!
//! The controller owns its own `Store` connection and runs on a named thread,
//! independent of the management API accept loop and worker pool. API handlers
//! only persist state and coalesce a non-blocking wakeup on a capacity-one
//! channel; all managed-sync transitions and job submissions happen here.
//!
//! Since T20-A the loop no longer scans the whole sync store on a fixed
//! interval. Instead it keeps:
//!
//! - a monotonic timer queue derived from persisted `nextPollAtMs`
//!   (`SyncSchedule::due_at_ms`), used to wait exactly until the earliest due
//!   deadline,
//! - a bounded dirty set fed by API mutations and the scheduler terminal-state
//!   hook, re-read from persistence before any transition,
//! - a periodic fallback that re-reads only records with an outstanding job or
//!   check, so a lost terminal wake is still noticed within `syncTickMs`,
//! - a full persisted scan for startup recovery, dirty-set overflow and
//!   non-targeted wakes.
//!
//! Wakes are hints only: every action first reloads the sync record and, for
//! active steps, the scheduler job. The loop is bounded (one round at a time,
//! bounded queue and rings) and a stop check is honoured between records and
//! before every wait, so shutdown does not start new work.

use super::settings::Settings;
use super::store::Store;
use super::sync::{self, SyncSchedule};
use crate::runtime::{Runtime, SyncWake, WakeBatch, WakeEntry, unix_ms};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const TIMER_SAMPLE_RING: usize = 256;
const WAKE_SAMPLE_RING: usize = 512;
const EXPOSED_TIMER_SAMPLES: usize = 64;
const EXPOSED_WAKE_SAMPLES: usize = 32;
/// Windows `Condvar::wait_timeout` (used by `mpsc::recv_timeout`) can round up
/// to the ~15.6 ms system tick. When a persisted timer is the earliest waiter
/// we wait coarsely until this window before the deadline and finish with
/// high-resolution sleeps (Rust std uses a high-resolution waitable timer),
/// checking the wake channel between slices. Signalling during the coarse
/// wait still wakes immediately.
const PRECISE_WINDOW: Duration = Duration::from_millis(25);
const PRECISE_SLICE: Duration = Duration::from_micros(500);

enum WaitOutcome {
    Signaled,
    TimedOut,
    Disconnected,
}

fn wait_for_signal(rx: &mpsc::Receiver<()>, timeout: Duration, precise: bool) -> WaitOutcome {
    if timeout.is_zero() {
        return WaitOutcome::TimedOut;
    }
    if !precise {
        return match rx.recv_timeout(timeout) {
            Ok(()) => WaitOutcome::Signaled,
            Err(mpsc::RecvTimeoutError::Timeout) => WaitOutcome::TimedOut,
            Err(mpsc::RecvTimeoutError::Disconnected) => WaitOutcome::Disconnected,
        };
    }
    let deadline = Instant::now() + timeout;
    if let Some(coarse_until) = deadline.checked_sub(PRECISE_WINDOW) {
        let coarse = coarse_until.saturating_duration_since(Instant::now());
        if !coarse.is_zero() {
            match rx.recv_timeout(coarse) {
                Ok(()) => return WaitOutcome::Signaled,
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    return WaitOutcome::Disconnected;
                }
            }
        }
    }
    loop {
        match rx.try_recv() {
            Ok(()) => return WaitOutcome::Signaled,
            Err(mpsc::TryRecvError::Disconnected) => return WaitOutcome::Disconnected,
            Err(mpsc::TryRecvError::Empty) => {}
        }
        let now = Instant::now();
        if now >= deadline {
            return WaitOutcome::TimedOut;
        }
        std::thread::sleep((deadline - now).min(PRECISE_SLICE));
    }
}

#[derive(Clone, Copy)]
struct TimerSample {
    deadline_ms: u64,
    fired_ms: u64,
    late_us: u64,
}

#[derive(Clone, Copy)]
struct WakeSample {
    enqueued_ms: u64,
    completed_ms: u64,
    latency_us: u64,
}

#[derive(Default)]
struct MetricRings {
    timers: VecDeque<TimerSample>,
    wakes: VecDeque<WakeSample>,
}

fn push_bounded<T>(queue: &mut VecDeque<T>, item: T, limit: usize) {
    if queue.len() >= limit {
        queue.pop_front();
    }
    queue.push_back(item);
}

fn micros(duration: Duration) -> u64 {
    duration.as_micros().min(u64::MAX as u128) as u64
}

fn duration_ms(duration: Duration) -> u64 {
    duration.as_millis().min(u64::MAX as u128) as u64
}

/// Nearest-rank percentile over the bounded recent sample ring. Empty rings
/// report zero so the metric schema stays stable before the first event.
fn percentile(values: &mut [u64], quantile: usize) -> u64 {
    if values.is_empty() {
        return 0;
    }
    values.sort_unstable();
    let rank = values.len().saturating_mul(quantile).div_ceil(100);
    let index = rank.saturating_sub(1).min(values.len() - 1);
    values[index]
}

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
    sleeps: AtomicU64,
    wakeups: AtomicU64,
    timeouts: AtomicU64,
    full_scans: AtomicU64,
    fallback_scans: AtomicU64,
    fallback_records: AtomicU64,
    targeted_batches: AtomicU64,
    targeted_records: AtomicU64,
    timer_fires: AtomicU64,
    timer_early: AtomicU64,
    timer_late_us: AtomicU64,
    timer_late_max_us: AtomicU64,
    job_wake_count: AtomicU64,
    idle_rounds: AtomicU64,
    idle_sleeps: AtomicU64,
    idle_sleep_us: AtomicU64,
    rings: Mutex<MetricRings>,
    wake: Mutex<Option<Arc<SyncWake>>>,
}

impl ControllerMetrics {
    /// Attach the wake handle whose producer-side counters are projected into
    /// the controller snapshot. Called once while the server is being built.
    pub(crate) fn attach_wake(&self, wake: Arc<SyncWake>) {
        if let Ok(mut slot) = self.wake.lock() {
            *slot = Some(wake);
        }
    }

    /// Record one full persisted scan. Kept separate from targeted rounds so
    /// `scanFailed`/`scanUs` retain their historical meaning.
    pub(super) fn scan(&self, duration: Duration, failed: bool) {
        self.scan_failed.store(failed, Ordering::Relaxed);
        self.scan_us.store(micros(duration), Ordering::Relaxed);
        if failed {
            self.scan_errors.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn running(&self) -> bool {
        self.running.load(Ordering::Acquire)
    }

    fn round(&self, duration: Duration, failed: bool) {
        self.ticks.fetch_add(1, Ordering::Relaxed);
        if failed {
            self.errors.fetch_add(1, Ordering::Relaxed);
        }
        let micros = micros(duration);
        self.last_tick_at_ms.store(unix_ms(), Ordering::Relaxed);
        self.last_tick_duration_us.store(micros, Ordering::Relaxed);
        let previous = self.max_tick_duration_us.load(Ordering::Relaxed);
        if micros > previous {
            self.max_tick_duration_us.store(micros, Ordering::Relaxed);
        }
    }

    fn record_timer(&self, deadline_ms: u64, fired_ms: u64, late_us: u64) {
        self.timer_fires.fetch_add(1, Ordering::Relaxed);
        self.timer_late_us.store(late_us, Ordering::Relaxed);
        let previous = self.timer_late_max_us.load(Ordering::Relaxed);
        if late_us > previous {
            self.timer_late_max_us.store(late_us, Ordering::Relaxed);
        }
        if let Ok(mut rings) = self.rings.lock() {
            push_bounded(
                &mut rings.timers,
                TimerSample {
                    deadline_ms,
                    fired_ms,
                    late_us,
                },
                TIMER_SAMPLE_RING,
            );
        }
    }

    fn record_job_wake(&self, entry: &WakeEntry, completed: Instant, completed_ms: u64) {
        let latency_us = completed
            .saturating_duration_since(entry.enqueued_at)
            .as_micros()
            .min(u64::MAX as u128) as u64;
        self.job_wake_count.fetch_add(1, Ordering::Relaxed);
        if let Ok(mut rings) = self.rings.lock() {
            push_bounded(
                &mut rings.wakes,
                WakeSample {
                    enqueued_ms: entry.enqueued_at_ms,
                    completed_ms,
                    latency_us,
                },
                WAKE_SAMPLE_RING,
            );
        }
    }

    pub(crate) fn snapshot(&self) -> Value {
        let (timers, wakes) = self
            .rings
            .lock()
            .map(|rings| {
                (
                    rings.timers.iter().copied().collect::<Vec<_>>(),
                    rings.wakes.iter().copied().collect::<Vec<_>>(),
                )
            })
            .unwrap_or_default();
        let mut timer_late: Vec<u64> = timers.iter().map(|sample| sample.late_us).collect();
        let mut wake_latency: Vec<u64> = wakes.iter().map(|sample| sample.latency_us).collect();
        let timer_samples: Vec<Value> = timers
            .iter()
            .rev()
            .take(EXPOSED_TIMER_SAMPLES)
            .map(|sample| {
                json!({
                    "deadlineAtMs": sample.deadline_ms,
                    "firedAtMs": sample.fired_ms,
                    "lateUs": sample.late_us,
                })
            })
            .collect();
        let wake_samples: Vec<Value> = wakes
            .iter()
            .rev()
            .take(EXPOSED_WAKE_SAMPLES)
            .map(|sample| {
                json!({
                    "enqueuedAtMs": sample.enqueued_ms,
                    "completedAtMs": sample.completed_ms,
                    "latencyUs": sample.latency_us,
                })
            })
            .collect();
        let timer_p50 = percentile(&mut timer_late, 50);
        let timer_p95 = percentile(&mut timer_late, 95);
        let timer_p99 = percentile(&mut timer_late, 99);
        let wake_p50 = percentile(&mut wake_latency, 50);
        let wake_p95 = percentile(&mut wake_latency, 95);
        let wake_p99 = percentile(&mut wake_latency, 99);
        let mut value = json!({
            "running": self.running(),
            "ticks": self.ticks.load(Ordering::Relaxed),
            "scanUs": self.scan_us.load(Ordering::Relaxed),
            "scanErrors": self.scan_errors.load(Ordering::Relaxed),
            "scanFailed": self.scan_failed.load(Ordering::Relaxed),
            "errors": self.errors.load(Ordering::Relaxed),
            "lastTickAtMs": self.last_tick_at_ms.load(Ordering::Relaxed),
            "lastTickDurationMs": self.last_tick_duration_us.load(Ordering::Relaxed) as f64 / 1000.0,
            "maxTickDurationMs": self.max_tick_duration_us.load(Ordering::Relaxed) as f64 / 1000.0,
            "sleeps": self.sleeps.load(Ordering::Relaxed),
            "wakeups": self.wakeups.load(Ordering::Relaxed),
            "timeouts": self.timeouts.load(Ordering::Relaxed),
            "fullScans": self.full_scans.load(Ordering::Relaxed),
            "fallbackScans": self.fallback_scans.load(Ordering::Relaxed),
            "fallbackRecords": self.fallback_records.load(Ordering::Relaxed),
            "targetedBatches": self.targeted_batches.load(Ordering::Relaxed),
            "targetedRecords": self.targeted_records.load(Ordering::Relaxed),
            "timerFires": self.timer_fires.load(Ordering::Relaxed),
            "timerEarly": self.timer_early.load(Ordering::Relaxed),
            "timerLateUs": self.timer_late_us.load(Ordering::Relaxed),
            "timerLateMaxUs": self.timer_late_max_us.load(Ordering::Relaxed),
            "timerLateP50Us": timer_p50,
            "timerLateP95Us": timer_p95,
            "timerLateP99Us": timer_p99,
            "timerSamples": timer_samples,
            "jobTerminalWakeCount": self.job_wake_count.load(Ordering::Relaxed),
            "jobTerminalWakeP50Us": wake_p50,
            "jobTerminalWakeP95Us": wake_p95,
            "jobTerminalWakeP99Us": wake_p99,
            "jobTerminalWakeSamples": wake_samples,
            "idleRounds": self.idle_rounds.load(Ordering::Relaxed),
            "idleSleeps": self.idle_sleeps.load(Ordering::Relaxed),
            "idleSleepMs": self.idle_sleep_us.load(Ordering::Relaxed) as f64 / 1000.0,
            // Wake-set counters always exist; the coordinator overwrites them
            // from the attached SyncWake snapshot below.
            "queueCapacity": 0,
            "queueDepth": 0,
            "queueFull": false,
            "queueOverflow": 0,
            "wakeSignals": 0,
            "wakeSignalsCoalesced": 0,
            "wakeAllRequests": 0,
            "wakeJobRequests": 0,
            "wakeRecordRequests": 0,
            "wakeIdsOffered": 0,
            "wakeIdsQueued": 0,
            "wakeIdsDeduped": 0,
            "wakeIdsDropped": 0,
            "wakeIdsCoalescedByFull": 0,
        });
        let wake = self.wake.lock().ok().and_then(|slot| slot.clone());
        if let Some(wake) = wake {
            let stats = wake.snapshot();
            if let (Some(object), Some(stats)) = (value.as_object_mut(), stats.as_object()) {
                for (key, stat) in stats {
                    object.insert(key.clone(), stat.clone());
                }
            }
        }
        value
    }
}

/// Ordered deadline view keyed by `(dueAtMs, syncId)`. Each id has at most one
/// timer; setting a new deadline replaces the previous one. The map resolves to
/// the earliest deadline in O(log n) without scanning sync records.
#[derive(Default)]
struct TimerQueue {
    order: BTreeMap<(u64, String), ()>,
    by_id: HashMap<String, u64>,
}

impl TimerQueue {
    fn set(&mut self, id: &str, due_ms: Option<u64>) {
        self.remove(id);
        if let Some(due) = due_ms {
            self.order.insert((due, id.to_owned()), ());
            self.by_id.insert(id.to_owned(), due);
        }
    }

    fn remove(&mut self, id: &str) {
        if let Some(due) = self.by_id.remove(id) {
            self.order.remove(&(due, id.to_owned()));
        }
    }

    fn next_deadline(&self) -> Option<u64> {
        self.order.keys().next().map(|(due, _)| *due)
    }

    fn pop_due(&mut self, now_ms: u64) -> Vec<(String, u64)> {
        let mut due = Vec::new();
        while let Some(key) = self.order.keys().next().cloned() {
            if key.0 > now_ms {
                break;
            }
            self.order.remove(&key);
            self.by_id.remove(&key.1);
            due.push((key.1, key.0));
        }
        due
    }

    fn clear(&mut self) {
        self.order.clear();
        self.by_id.clear();
    }
}

/// Controller-owned scheduling state, rebuilt from persistent sync records.
#[derive(Default)]
struct ScheduleState {
    timers: TimerQueue,
    /// Records with an outstanding external completion (active managed job).
    /// These are re-read on the fallback cadence so a lost terminal wake cannot
    /// stall a sync; records merely waiting on a future timer do not need it.
    fallback: BTreeSet<String>,
}

impl ScheduleState {
    fn apply(&mut self, schedule: SyncSchedule) {
        self.timers.set(&schedule.id, schedule.due_at_ms);
        if schedule.fallback {
            self.fallback.insert(schedule.id);
        } else {
            self.fallback.remove(&schedule.id);
        }
    }

    fn rebuild(&mut self, schedules: Vec<SyncSchedule>) {
        self.timers.clear();
        self.fallback.clear();
        for schedule in schedules {
            self.apply(schedule);
        }
    }
}

trait Processor {
    fn scan_all(
        &mut self,
        stop: &AtomicBool,
        metrics: &ControllerMetrics,
    ) -> Result<Vec<SyncSchedule>, &'static str>;

    fn process_ids(
        &mut self,
        ids: &[String],
        stop: &AtomicBool,
    ) -> Result<Vec<SyncSchedule>, &'static str>;
}

struct LiveProcessor {
    runtime: Arc<Runtime>,
    store: Store,
    tick_ms: u64,
}

impl Processor for LiveProcessor {
    fn scan_all(
        &mut self,
        stop: &AtomicBool,
        metrics: &ControllerMetrics,
    ) -> Result<Vec<SyncSchedule>, &'static str> {
        sync::tick_all(&self.runtime, &mut self.store, stop, metrics, self.tick_ms)
    }

    fn process_ids(
        &mut self,
        ids: &[String],
        stop: &AtomicBool,
    ) -> Result<Vec<SyncSchedule>, &'static str> {
        sync::tick_ids(&self.runtime, &mut self.store, stop, ids, self.tick_ms)
    }
}

pub(crate) struct Controller {
    stop: Arc<AtomicBool>,
    wake: Arc<SyncWake>,
    thread: Option<JoinHandle<()>>,
}

impl Controller {
    /// Spawn the independent control loop. `wake` is the producer handle and
    /// `wake_rx` the receiving end of its capacity-one signal channel.
    pub(crate) fn spawn(
        runtime: Arc<Runtime>,
        store: Store,
        settings: &Settings,
        wake: Arc<SyncWake>,
        wake_rx: mpsc::Receiver<()>,
        metrics: Arc<ControllerMetrics>,
    ) -> Result<Self, String> {
        let stop = Arc::new(AtomicBool::new(false));
        let thread_stop = stop.clone();
        let interval = Duration::from_millis(settings.sync_tick_ms.max(1));
        let tick_ms = settings.sync_tick_ms.max(1);
        let thread_wake = wake.clone();
        let thread = thread::Builder::new()
            .name("sync-controller".into())
            .spawn(move || {
                let mut processor = LiveProcessor {
                    runtime,
                    store,
                    tick_ms,
                };
                run_loop(
                    &mut processor,
                    &thread_wake,
                    &wake_rx,
                    interval,
                    &thread_stop,
                    &metrics,
                );
            })
            .map_err(|_| "cannot start sync controller".to_owned())?;
        Ok(Self {
            stop,
            wake,
            thread: Some(thread),
        })
    }
}

impl Drop for Controller {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        // Wake a controller sleeping on a long timer so shutdown is prompt.
        self.wake.signal();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn run_loop<P: Processor>(
    processor: &mut P,
    wake: &Arc<SyncWake>,
    wake_rx: &mpsc::Receiver<()>,
    interval: Duration,
    stop: &AtomicBool,
    metrics: &ControllerMetrics,
) {
    let interval = if interval.is_zero() {
        Duration::from_millis(1)
    } else {
        interval
    };
    metrics.running.store(true, Ordering::Release);
    let mut state = ScheduleState::default();
    let mut full_due = true;
    let mut full_retry: Option<Instant> = None;
    let mut next_fallback = Instant::now() + interval;
    let mut next_heartbeat = Instant::now();

    while !stop.load(Ordering::Acquire) {
        let wait_started = Instant::now();
        let now_ms = unix_ms();
        let timer_target = state.timers.next_deadline().map(|deadline| {
            (
                deadline,
                wait_started + Duration::from_millis(deadline.saturating_sub(now_ms)),
            )
        });
        let fallback_at = (!state.fallback.is_empty()).then_some(next_fallback);
        let full_at = if full_due {
            Some(wait_started)
        } else {
            full_retry
        };
        let mut wait_until = next_heartbeat;
        if let Some((_, target)) = timer_target
            && target < wait_until
        {
            wait_until = target;
        }
        if let Some(at) = fallback_at
            && at < wait_until
        {
            wait_until = at;
        }
        if let Some(at) = full_at
            && at < wait_until
        {
            wait_until = at;
        }
        let timeout = wait_until.saturating_duration_since(wait_started);
        let precise = timer_target.is_some();
        let mut signaled = false;
        let mut timed_out = false;
        let mut waited = Duration::ZERO;
        if timeout.is_zero() {
            // A deadline or the initial recovery scan is already due. Do not
            // block, but still coalesce any pending wake hints.
            while wake_rx.try_recv().is_ok() {
                signaled = true;
            }
        } else {
            metrics.sleeps.fetch_add(1, Ordering::Relaxed);
            let sleep_started = Instant::now();
            match wait_for_signal(wake_rx, timeout, precise) {
                WaitOutcome::Signaled => {
                    signaled = true;
                }
                WaitOutcome::TimedOut => {
                    timed_out = true;
                    metrics.timeouts.fetch_add(1, Ordering::Relaxed);
                }
                WaitOutcome::Disconnected => break,
            }
            waited = sleep_started.elapsed();
        }
        while wake_rx.try_recv().is_ok() {
            signaled = true;
        }
        if signaled {
            metrics.wakeups.fetch_add(1, Ordering::Relaxed);
        }
        if stop.load(Ordering::Acquire) {
            break;
        }

        let after_wait = Instant::now();
        let now_ms = unix_ms();
        if timed_out
            && !signaled
            && let Some((deadline, target)) = timer_target
            && after_wait >= target
            && now_ms < deadline
        {
            // The monotonic wait elapsed but the wall clock is still before the
            // persisted deadline (for example after a backwards clock step).
            // Do not poll early; re-arm using the new remaining time.
            metrics.timer_early.fetch_add(1, Ordering::Relaxed);
        }

        let round_started = Instant::now();
        let batch = wake.take();
        let due_timers = state.timers.pop_due(now_ms);
        for (_, deadline) in &due_timers {
            let fired_ms = unix_ms();
            let late_us = fired_ms.saturating_sub(*deadline).saturating_mul(1000);
            metrics.record_timer(*deadline, fired_ms, late_us);
        }

        let (batch_all, batch_entries) = match batch {
            WakeBatch::All => (true, Vec::new()),
            WakeBatch::Empty => (false, Vec::new()),
            WakeBatch::Ids(entries) => (false, entries),
        };
        let full_retry_due = full_retry.is_some_and(|at| after_wait >= at);
        let fallback_due = !state.fallback.is_empty() && after_wait >= next_fallback;
        let run_full = full_due || batch_all || full_retry_due;
        let mut did_work = false;
        let mut failed = false;

        if run_full {
            full_due = false;
            full_retry = None;
            did_work = true;
            metrics.full_scans.fetch_add(1, Ordering::Relaxed);
            match processor.scan_all(stop, metrics) {
                Ok(schedules) => {
                    state.rebuild(schedules);
                    let completed = Instant::now();
                    let completed_ms = unix_ms();
                    // Terminal hints folded into a full scan still contribute to
                    // the commit-to-processing latency distribution.
                    for entry in &batch_entries {
                        metrics.record_job_wake(entry, completed, completed_ms);
                    }
                    next_fallback = Instant::now() + interval;
                }
                Err(_) => {
                    failed = true;
                    // Retry the persisted full scan on the next cadence. Keep
                    // the last known schedule so an intermittent store failure
                    // cannot silently drop active fallback coverage.
                    full_retry = Some(Instant::now() + interval);
                }
            }
        } else {
            if fallback_due {
                did_work = true;
                metrics.fallback_scans.fetch_add(1, Ordering::Relaxed);
                let ids: Vec<String> = state.fallback.iter().cloned().collect();
                match processor.process_ids(&ids, stop) {
                    Ok(schedules) => {
                        metrics
                            .fallback_records
                            .fetch_add(schedules.len() as u64, Ordering::Relaxed);
                        for schedule in schedules {
                            state.apply(schedule);
                        }
                    }
                    Err(_) => {
                        failed = true;
                    }
                }
                next_fallback = Instant::now() + interval;
            }
            let mut ids: Vec<String> = Vec::new();
            let mut seen: BTreeSet<String> = BTreeSet::new();
            for entry in &batch_entries {
                if seen.insert(entry.id.clone()) {
                    ids.push(entry.id.clone());
                }
            }
            for (id, _) in &due_timers {
                if seen.insert(id.clone()) {
                    ids.push(id.clone());
                }
            }
            if !ids.is_empty() {
                did_work = true;
                metrics.targeted_batches.fetch_add(1, Ordering::Relaxed);
                match processor.process_ids(&ids, stop) {
                    Ok(schedules) => {
                        metrics
                            .targeted_records
                            .fetch_add(schedules.len() as u64, Ordering::Relaxed);
                        for schedule in schedules {
                            state.apply(schedule);
                        }
                        let completed = Instant::now();
                        let completed_ms = unix_ms();
                        for entry in &batch_entries {
                            metrics.record_job_wake(entry, completed, completed_ms);
                        }
                    }
                    Err(_) => {
                        failed = true;
                        // Transient store/conflict failure: retry the popped
                        // timers and keep outstanding job ids on the fallback
                        // set instead of spinning on an immediately due deadline.
                        let retry_at = unix_ms().saturating_add(duration_ms(interval));
                        for id in &ids {
                            state.timers.set(id, Some(retry_at));
                        }
                        for entry in &batch_entries {
                            state.fallback.insert(entry.id.clone());
                        }
                    }
                }
            }
        }

        let elapsed = round_started.elapsed();
        metrics.round(elapsed, failed);
        next_heartbeat = Instant::now() + interval;
        if !did_work {
            metrics.idle_rounds.fetch_add(1, Ordering::Relaxed);
            if timed_out {
                metrics.idle_sleeps.fetch_add(1, Ordering::Relaxed);
                let previous = metrics.idle_sleep_us.load(Ordering::Relaxed);
                metrics
                    .idle_sleep_us
                    .store(previous.saturating_add(micros(waited)), Ordering::Relaxed);
            }
        }
    }
    metrics.running.store(false, Ordering::Release);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::console::Command;
    use std::thread;

    fn schedule(id: &str, due_at_ms: Option<u64>, fallback: bool) -> SyncSchedule {
        SyncSchedule {
            id: id.to_owned(),
            due_at_ms,
            fallback,
        }
    }

    #[test]
    fn timer_queue_orders_and_replaces_deadlines() {
        let mut queue = TimerQueue::default();
        queue.set("a", Some(200));
        queue.set("b", Some(50));
        queue.set("c", Some(100));
        assert_eq!(queue.next_deadline(), Some(50));
        assert_eq!(queue.pop_due(60), vec![("b".to_owned(), 50)]);
        assert_eq!(queue.next_deadline(), Some(100));
        // Re-arming the same id replaces the old deadline without duplicates.
        queue.set("a", Some(20));
        assert_eq!(queue.next_deadline(), Some(20));
        assert_eq!(
            queue.pop_due(100),
            vec![("a".to_owned(), 20), ("c".to_owned(), 100)]
        );
        assert_eq!(queue.next_deadline(), None);
        queue.set("d", Some(10));
        queue.set("d", None);
        assert_eq!(queue.next_deadline(), None);
        assert!(queue.pop_due(1_000).is_empty());
    }

    #[test]
    fn wake_set_dedupes_bounds_and_escalates_to_full_scan() {
        let (wake, _rx) = SyncWake::new(3);
        wake.wake_records(&["a".into(), "b".into(), "a".into(), "bad id!".into()]);
        let snap = wake.snapshot();
        assert_eq!(snap["queueDepth"], 2);
        assert_eq!(snap["queueFull"], false);
        assert_eq!(snap["wakeIdsOffered"], 4);
        assert_eq!(snap["wakeIdsQueued"], 2);
        assert_eq!(snap["wakeIdsDeduped"], 1);
        assert_eq!(snap["wakeIdsDropped"], 1);
        assert_eq!(snap["queueOverflow"], 0);
        let entries = match wake.take() {
            WakeBatch::Ids(entries) => entries,
            other => panic!("expected coalesced ids, got {other:?}"),
        };
        assert_eq!(entries.len(), 2);
        assert!(entries.iter().all(|entry| !entry.job));
        assert!(matches!(wake.take(), WakeBatch::Empty));

        // A terminal job hint upgrades an API-pending id in place and keeps a
        // single deduplicated entry per id.
        wake.wake_records(&["a".into()]);
        wake.wake_jobs(&["a".into(), "b".into()]);
        let entries = match wake.take() {
            WakeBatch::Ids(entries) => entries,
            other => panic!("expected upgraded ids, got {other:?}"),
        };
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].id, "a");
        assert!(entries[0].job);
        assert_eq!(entries[1].id, "b");
        assert!(entries[1].job);
        let snap = wake.snapshot();
        assert_eq!(snap["wakeJobRequests"], 1);
        assert_eq!(snap["wakeRecordRequests"], 2);

        // Overflowing the bounded dirty set is not a lost wake: it escalates
        // to a full persisted scan and clears the per-id set.
        let (wake, _rx) = SyncWake::new(2);
        wake.wake_jobs(&["a".into(), "b".into(), "c".into()]);
        let snap = wake.snapshot();
        assert_eq!(snap["queueFull"], true);
        assert_eq!(snap["queueDepth"], 0);
        assert_eq!(snap["queueOverflow"], 1);
        assert_eq!(snap["wakeIdsDropped"], 3);
        assert!(matches!(wake.take(), WakeBatch::All));
        assert!(matches!(wake.take(), WakeBatch::Empty));

        // A full wake coalesces pending ids into the full-scan flag.
        let (wake, _rx) = SyncWake::new(4);
        wake.wake_records(&["a".into(), "b".into()]);
        wake.wake_all();
        let snap = wake.snapshot();
        assert_eq!(snap["queueFull"], true);
        assert_eq!(snap["queueDepth"], 0);
        assert_eq!(snap["wakeIdsCoalescedByFull"], 2);
        assert_eq!(snap["queueOverflow"], 0);
        assert!(matches!(wake.take(), WakeBatch::All));
    }

    #[test]
    fn controller_metrics_snapshot_exposes_wake_timer_and_latency_fields() {
        let metrics = ControllerMetrics::default();
        assert!(!metrics.running());
        metrics.scan(Duration::from_millis(2), true);
        let snap = metrics.snapshot();
        assert_eq!(snap["scanFailed"], true);
        assert_eq!(snap["scanErrors"], 1);
        assert_eq!(snap["queueCapacity"], 0);
        for key in [
            "ticks",
            "errors",
            "sleeps",
            "wakeups",
            "timeouts",
            "fullScans",
            "fallbackScans",
            "fallbackRecords",
            "targetedBatches",
            "targetedRecords",
            "timerFires",
            "timerEarly",
            "timerLateUs",
            "timerLateMaxUs",
            "timerLateP50Us",
            "timerLateP95Us",
            "timerLateP99Us",
            "timerSamples",
            "jobTerminalWakeCount",
            "jobTerminalWakeP50Us",
            "jobTerminalWakeP95Us",
            "jobTerminalWakeP99Us",
            "jobTerminalWakeSamples",
            "queueOverflow",
            "queueDepth",
            "idleRounds",
            "idleSleeps",
            "idleSleepMs",
        ] {
            assert!(snap.get(key).is_some(), "missing controller metric {key}");
        }
    }

    #[test]
    fn runtime_wake_api_coalesces_without_blocking_and_clears() {
        let (shutdown, _commands) = mpsc::sync_channel::<Command>(1);
        let runtime = Runtime {
            role: crate::Role::Coordinator,
            node_id: "test".into(),
            control: None,
            jobs: Arc::new(Mutex::new(None)),
            shutdown,
            config_summary: json!({}),
            sync_wake: Mutex::new(None),
        };
        let (wake, _rx) = SyncWake::new(8);
        assert!(runtime.install_sync_wake(wake.clone()));
        runtime.wake_sync_ids(&["a".into()]);
        runtime.wake_sync_jobs(&["a".into(), "b".into()]);
        let entries = match wake.take() {
            WakeBatch::Ids(entries) => entries,
            other => panic!("expected targeted ids, got {other:?}"),
        };
        assert_eq!(
            entries
                .iter()
                .map(|entry| (entry.id.as_str(), entry.job))
                .collect::<Vec<_>>(),
            vec![("a", true), ("b", true)]
        );
        runtime.wake_sync_controller();
        assert!(matches!(wake.take(), WakeBatch::All));

        runtime.clear_sync_wake();
        runtime.wake_sync_ids(&["c".into()]);
        runtime.wake_sync_jobs(&["d".into()]);
        runtime.wake_sync_controller();
        assert!(matches!(wake.take(), WakeBatch::Empty));
    }

    #[derive(Clone, Debug)]
    struct CallRecord {
        at: Instant,
        at_ms: u64,
        scan: bool,
        ids: Vec<String>,
    }

    type Calls = Arc<Mutex<Vec<CallRecord>>>;
    type ScanFn = Box<dyn FnMut() -> Result<Vec<SyncSchedule>, &'static str> + Send>;
    type ProcessFn = Box<dyn FnMut(&[String]) -> Result<Vec<SyncSchedule>, &'static str> + Send>;

    struct TestProcessor {
        calls: Calls,
        scan: ScanFn,
        process: ProcessFn,
    }

    impl Processor for TestProcessor {
        fn scan_all(
            &mut self,
            _stop: &AtomicBool,
            _metrics: &ControllerMetrics,
        ) -> Result<Vec<SyncSchedule>, &'static str> {
            if let Ok(mut calls) = self.calls.lock() {
                calls.push(CallRecord {
                    at: Instant::now(),
                    at_ms: unix_ms(),
                    scan: true,
                    ids: Vec::new(),
                });
            }
            (self.scan)()
        }

        fn process_ids(
            &mut self,
            ids: &[String],
            _stop: &AtomicBool,
        ) -> Result<Vec<SyncSchedule>, &'static str> {
            if let Ok(mut calls) = self.calls.lock() {
                calls.push(CallRecord {
                    at: Instant::now(),
                    at_ms: unix_ms(),
                    scan: false,
                    ids: ids.to_vec(),
                });
            }
            (self.process)(ids)
        }
    }

    struct LoopHarness {
        calls: Calls,
        metrics: Arc<ControllerMetrics>,
        wake: Arc<SyncWake>,
        stop: Arc<AtomicBool>,
        handle: Option<thread::JoinHandle<()>>,
    }

    impl LoopHarness {
        fn start<F, G>(interval: Duration, scan: F, process: G) -> Self
        where
            F: FnMut() -> Result<Vec<SyncSchedule>, &'static str> + Send + 'static,
            G: FnMut(&[String]) -> Result<Vec<SyncSchedule>, &'static str> + Send + 'static,
        {
            let calls: Calls = Arc::new(Mutex::new(Vec::new()));
            let metrics = Arc::new(ControllerMetrics::default());
            let (wake, rx) = SyncWake::new(128);
            metrics.attach_wake(wake.clone());
            let stop = Arc::new(AtomicBool::new(false));
            let stop_thread = stop.clone();
            let wake_thread = wake.clone();
            let metrics_thread = metrics.clone();
            let calls_thread = calls.clone();
            let mut processor = TestProcessor {
                calls: calls_thread,
                scan: Box::new(scan),
                process: Box::new(process),
            };
            let handle = thread::spawn(move || {
                run_loop(
                    &mut processor,
                    &wake_thread,
                    &rx,
                    interval,
                    &stop_thread,
                    &metrics_thread,
                );
            });
            Self {
                calls,
                metrics,
                wake,
                stop,
                handle: Some(handle),
            }
        }

        fn calls(&self) -> Vec<CallRecord> {
            self.calls
                .lock()
                .map(|calls| calls.clone())
                .unwrap_or_default()
        }

        fn wait_for<F>(&self, timeout: Duration, predicate: F) -> Vec<CallRecord>
        where
            F: Fn(&[CallRecord]) -> bool,
        {
            let deadline = Instant::now() + timeout;
            loop {
                let calls = self.calls();
                if predicate(&calls) {
                    return calls;
                }
                assert!(
                    Instant::now() < deadline,
                    "controller call condition not reached: {calls:?}"
                );
                thread::sleep(Duration::from_millis(5));
            }
        }

        fn shutdown(&mut self) {
            self.stop.store(true, Ordering::Release);
            self.wake.signal();
            if let Some(handle) = self.handle.take() {
                let _ = handle.join();
            }
        }
    }

    impl Drop for LoopHarness {
        fn drop(&mut self) {
            self.shutdown();
        }
    }

    fn any_scan(calls: &[CallRecord]) -> bool {
        calls.iter().any(|call| call.scan)
    }

    fn targeted(calls: &[CallRecord], id: &str) -> bool {
        calls
            .iter()
            .any(|call| !call.scan && call.ids.iter().any(|got| got == id))
    }

    fn wait_metric<F>(metrics: &ControllerMetrics, timeout: Duration, predicate: F) -> Value
    where
        F: Fn(&Value) -> bool,
    {
        let deadline = Instant::now() + timeout;
        loop {
            let snap = metrics.snapshot();
            if predicate(&snap) {
                return snap;
            }
            assert!(
                Instant::now() < deadline,
                "controller metric condition not reached: {snap}"
            );
            thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn terminal_wake_merges_dedupes_and_processes_without_waiting_for_tick() {
        let mut harness = LoopHarness::start(
            Duration::from_millis(600),
            || Ok(vec![schedule("a", Some(unix_ms() + 60_000), false)]),
            |ids| Ok(ids.iter().map(|id| schedule(id, None, false)).collect()),
        );
        harness.wait_for(Duration::from_secs(2), any_scan);
        let sent = Instant::now();
        harness
            .wake
            .wake_jobs(&["a".into(), "b".into(), "a".into()]);
        let calls = harness.wait_for(Duration::from_secs(1), |calls| {
            targeted(calls, "a") && targeted(calls, "b")
        });
        let elapsed = sent.elapsed();
        assert!(
            elapsed < Duration::from_millis(500),
            "targeted wake waited for the tick: {elapsed:?}"
        );
        let batches: Vec<&CallRecord> = calls.iter().filter(|call| !call.scan).collect();
        assert_eq!(batches.len(), 1, "coalesced wake produced {batches:?}");
        assert_eq!(batches[0].ids, vec!["a".to_owned(), "b".to_owned()]);
        let snap = wait_metric(&harness.metrics, Duration::from_secs(1), |snap| {
            snap["targetedRecords"].as_u64().unwrap_or(0) >= 2
        });
        assert_eq!(snap["fullScans"], 1, "targeted wake must not rescan all");
        assert_eq!(snap["fallbackScans"], 0);
        assert_eq!(snap["timerFires"], 0);
        assert_eq!(snap["wakeJobRequests"], 1);
        assert!(snap["wakeIdsDeduped"].as_u64().unwrap() >= 1);
        // No busy loop after the targeted batch: no further processor calls.
        thread::sleep(Duration::from_millis(120));
        let calls = harness.calls();
        assert_eq!(calls.iter().filter(|call| call.scan).count(), 1);
        assert_eq!(calls.iter().filter(|call| !call.scan).count(), 1);
        harness.shutdown();
    }

    #[test]
    fn dirty_queue_overflow_escalates_to_full_scan_without_waiting_for_tick() {
        let mut harness = LoopHarness::start(
            Duration::from_millis(1_000),
            || Ok(vec![schedule("a", Some(unix_ms() + 60_000), false)]),
            |ids| Ok(ids.iter().map(|id| schedule(id, None, false)).collect()),
        );
        harness.wait_for(Duration::from_secs(2), any_scan);
        let sent = Instant::now();
        let overflow: Vec<String> = (0..129).map(|index| format!("extra-{index}")).collect();
        harness.wake.wake_jobs(&overflow);
        let snap = wait_metric(&harness.metrics, Duration::from_secs(1), |snap| {
            snap["fullScans"].as_u64().unwrap_or(0) >= 2
        });
        assert!(
            sent.elapsed() < Duration::from_millis(800),
            "overflow waited for the next tick"
        );
        assert!(snap["queueOverflow"].as_u64().unwrap() >= 1);
        assert!(snap["wakeIdsDropped"].as_u64().unwrap() >= 1);
        assert_eq!(snap["targetedBatches"], 0, "overflow uses a full scan");
        harness.shutdown();
    }

    #[test]
    fn lost_terminal_wake_is_covered_by_periodic_fallback() {
        let mut harness = LoopHarness::start(
            Duration::from_millis(200),
            || Ok(vec![schedule("a", None, true)]),
            |_ids| Ok(vec![schedule("a", None, false)]),
        );
        let calls = harness.wait_for(Duration::from_secs(2), any_scan);
        let scan_at = calls.iter().find(|call| call.scan).unwrap().at;
        let calls = harness.wait_for(Duration::from_secs(2), |calls| targeted(calls, "a"));
        let first_target = calls.iter().find(|call| !call.scan).unwrap();
        let elapsed = first_target.at.duration_since(scan_at);
        assert!(
            elapsed >= Duration::from_millis(100),
            "fallback reconciled faster than its cadence: {elapsed:?}"
        );
        assert!(
            elapsed < Duration::from_millis(1_500),
            "fallback did not recover the lost wake: {elapsed:?}"
        );
        let snap = wait_metric(&harness.metrics, Duration::from_secs(1), |snap| {
            snap["fallbackScans"].as_u64().unwrap_or(0) >= 1
                && snap["fallbackRecords"].as_u64().unwrap_or(0) >= 1
        });
        assert_eq!(
            snap["targetedBatches"], 0,
            "fallback is not a terminal wake"
        );
        assert_eq!(snap["fullScans"], 1);
        // Once persistent state confirms the job is done, the fallback hint is
        // cleared and no further targeted work runs.
        thread::sleep(Duration::from_millis(200));
        let calls = harness.calls();
        assert_eq!(
            calls.iter().filter(|call| !call.scan).count(),
            1,
            "fallback kept polling after the job was reconciled: {calls:?}"
        );
        harness.shutdown();
    }

    #[test]
    fn timers_fire_at_earliest_deadline_and_never_early() {
        let start_ms = unix_ms();
        let deadlines: Vec<(String, u64)> = [("fast", 50u64), ("medium", 200), ("slow", 1000)]
            .into_iter()
            .map(|(id, delay)| (id.to_owned(), start_ms + delay))
            .collect();
        let scan_deadlines = deadlines.clone();
        let mut harness = LoopHarness::start(
            Duration::from_millis(1_000),
            move || {
                Ok(scan_deadlines
                    .iter()
                    .map(|(id, deadline)| schedule(id, Some(*deadline), false))
                    .collect())
            },
            |ids| Ok(ids.iter().map(|id| schedule(id, None, false)).collect()),
        );
        harness.wait_for(Duration::from_secs(2), any_scan);
        let calls = harness.wait_for(Duration::from_secs(4), |calls| {
            ["fast", "medium", "slow"]
                .iter()
                .all(|id| targeted(calls, id))
        });
        let target_calls: Vec<(String, u64)> = calls
            .iter()
            .filter(|call| !call.scan)
            .flat_map(|call| call.ids.iter().map(move |id| (id.clone(), call.at_ms)))
            .collect();
        assert_eq!(
            target_calls
                .iter()
                .map(|(id, _)| id.as_str())
                .collect::<Vec<_>>(),
            vec!["fast", "medium", "slow"]
        );
        for (id, at_ms) in &target_calls {
            let deadline = deadlines
                .iter()
                .find(|entry| entry.0.as_str() == id.as_str())
                .map(|entry| entry.1)
                .unwrap();
            assert!(
                *at_ms >= deadline,
                "timer {id} fired early: fired {at_ms} deadline {deadline}"
            );
            assert!(
                at_ms.saturating_sub(deadline) < 2_500,
                "timer {id} fired too late: {}ms",
                at_ms.saturating_sub(deadline)
            );
        }
        harness.shutdown();
        let snap = harness.metrics.snapshot();
        assert_eq!(snap["timerFires"], 3);
        assert_eq!(snap["timerEarly"], 0);
        let samples = snap["timerSamples"].as_array().unwrap();
        assert_eq!(samples.len(), 3);
        for sample in samples {
            let deadline = sample["deadlineAtMs"].as_u64().unwrap();
            let fired = sample["firedAtMs"].as_u64().unwrap();
            assert!(fired >= deadline);
            assert!(deadlines.iter().any(|entry| entry.1 == deadline));
        }
        assert!(snap["timerLateP99Us"].as_u64().unwrap() < 2_500_000);
    }

    #[test]
    fn processed_pause_settlement_cancels_its_timer() {
        let mut harness = LoopHarness::start(
            Duration::from_millis(1_000),
            || Ok(vec![schedule("a", Some(unix_ms() + 120), false)]),
            |_ids| Ok(vec![schedule("a", None, false)]),
        );
        harness.wait_for(Duration::from_secs(2), |calls| targeted(calls, "a"));
        thread::sleep(Duration::from_millis(260));
        let calls = harness.calls();
        assert_eq!(
            calls.iter().filter(|call| !call.scan).count(),
            1,
            "cleared timer fired again: {calls:?}"
        );
        harness.shutdown();
        let snap = harness.metrics.snapshot();
        assert_eq!(snap["timerFires"], 1);
        assert_eq!(snap["timerEarly"], 0);
    }

    #[test]
    fn idle_loop_heartbeats_without_rescans_or_busy_wait() {
        let mut harness = LoopHarness::start(
            Duration::from_millis(40),
            || Ok(Vec::new()),
            |_ids| Ok(Vec::new()),
        );
        harness.wait_for(Duration::from_secs(2), any_scan);
        thread::sleep(Duration::from_millis(300));
        harness.shutdown();
        let calls = harness.calls();
        assert_eq!(
            calls.iter().filter(|call| call.scan).count(),
            1,
            "idle controller rescanned the store"
        );
        assert_eq!(
            calls.iter().filter(|call| !call.scan).count(),
            0,
            "idle controller processed records"
        );
        let snap = harness.metrics.snapshot();
        let ticks = snap["ticks"].as_u64().unwrap();
        assert!(ticks >= 3, "compat heartbeat did not advance: {snap}");
        assert!(
            ticks <= 40,
            "controller busy-looped: {ticks} rounds in 300ms"
        );
        assert_eq!(snap["fullScans"], 1);
        assert_eq!(snap["fallbackScans"], 0);
        assert_eq!(snap["targetedBatches"], 0);
        assert_eq!(snap["timerFires"], 0);
        assert_eq!(snap["idleRounds"], ticks - 1);
        assert_eq!(snap["idleSleeps"], ticks - 1);
        let sleeps = snap["sleeps"].as_u64().unwrap();
        assert!(
            sleeps >= ticks - 1 && sleeps <= ticks,
            "unexpected sleep count {sleeps} for {ticks} rounds"
        );
    }

    #[test]
    fn startup_scan_recovers_overdue_poll_deadline_without_wake() {
        let started = Instant::now();
        let overdue = unix_ms().saturating_sub(5_000);
        let mut harness = LoopHarness::start(
            Duration::from_millis(1_000),
            move || Ok(vec![schedule("a", Some(overdue), false)]),
            |ids| Ok(ids.iter().map(|id| schedule(id, None, false)).collect()),
        );
        let calls = harness.wait_for(Duration::from_secs(2), |calls| targeted(calls, "a"));
        let first = calls.iter().find(|call| !call.scan).unwrap();
        assert!(
            first.at.duration_since(started) < Duration::from_millis(1_500),
            "recovered deadline was not processed promptly"
        );
        assert!(first.at_ms >= overdue);
        harness.shutdown();
        let snap = harness.metrics.snapshot();
        assert_eq!(snap["timerFires"], 1);
        assert_eq!(snap["timerEarly"], 0);
        assert!(
            snap["timerLateUs"].as_u64().unwrap() >= 4_000_000,
            "overdue lateness not recorded: {snap}"
        );
    }

    #[test]
    fn terminal_wake_records_commit_to_controller_processing_latency() {
        let mut harness = LoopHarness::start(
            Duration::from_millis(1_000),
            || Ok(vec![schedule("a", None, true)]),
            |ids| Ok(ids.iter().map(|id| schedule(id, None, false)).collect()),
        );
        harness.wait_for(Duration::from_secs(2), any_scan);
        harness.wake.wake_jobs(&["a".into()]);
        harness.wait_for(Duration::from_secs(1), |calls| targeted(calls, "a"));
        harness.shutdown();
        let snap = harness.metrics.snapshot();
        assert_eq!(snap["jobTerminalWakeCount"], 1);
        assert!(
            snap["jobTerminalWakeP50Us"].as_u64().unwrap() < 1_000_000,
            "terminal wake latency too high: {snap}"
        );
        let samples = snap["jobTerminalWakeSamples"].as_array().unwrap();
        assert_eq!(samples.len(), 1);
        assert!(samples[0]["enqueuedAtMs"].as_u64().unwrap() > 0);
        assert!(
            samples[0]["completedAtMs"].as_u64().unwrap()
                >= samples[0]["enqueuedAtMs"].as_u64().unwrap()
        );
        assert!(samples[0]["latencyUs"].as_u64().unwrap() < 1_000_000);
        assert!(snap["targetedRecords"].as_u64().unwrap() >= 1);
    }

    /// T20-A evidence benchmark. Runs the real controller thread and bounded
    /// SyncWake for 500 sequential terminal hints and reports the measured
    /// enqueue-to-processing-complete ring percentiles. The processor body is
    /// deliberately a no-op stub so this isolates controller wake latency from
    /// plugin/network work; sync-state correctness is covered by the sync and
    /// controller unit tests and the full integration suite.
    #[test]
    #[ignore = "T20-A latency benchmark; run explicitly with --ignored"]
    fn t20_controller_wake_latency_500() {
        let mut harness = LoopHarness::start(
            Duration::from_millis(1_000),
            || Ok(vec![schedule("idle", None, false)]),
            |ids| Ok(ids.iter().map(|id| schedule(id, None, false)).collect()),
        );
        harness.wait_for(Duration::from_secs(2), any_scan);
        let total = 500_u64;
        let started = Instant::now();
        for index in 0..total {
            let id = format!("bench-{index}");
            let before = harness.metrics.snapshot()["jobTerminalWakeCount"]
                .as_u64()
                .unwrap();
            harness.wake.wake_jobs(std::slice::from_ref(&id));
            let deadline = Instant::now() + Duration::from_secs(1);
            loop {
                let count = harness.metrics.snapshot()["jobTerminalWakeCount"]
                    .as_u64()
                    .unwrap();
                if count > before {
                    break;
                }
                assert!(Instant::now() < deadline, "wake {id} was not processed");
                thread::sleep(Duration::from_micros(50));
            }
        }
        let elapsed = started.elapsed();
        harness.shutdown();
        let snap = harness.metrics.snapshot();
        eprintln!(
            "T20_CONTROLLER_WAKE_BENCH {}",
            json!({
                "wakeCount": snap["jobTerminalWakeCount"],
                "p50Us": snap["jobTerminalWakeP50Us"],
                "p95Us": snap["jobTerminalWakeP95Us"],
                "p99Us": snap["jobTerminalWakeP99Us"],
                "elapsedMs": elapsed.as_millis(),
                "targetedBatches": snap["targetedBatches"],
                "queueOverflow": snap["queueOverflow"],
                "fullScans": snap["fullScans"],
            })
        );
        assert!(snap["jobTerminalWakeCount"].as_u64().unwrap() >= total);
        assert!(
            snap["jobTerminalWakeP99Us"].as_u64().unwrap() <= 10_000,
            "controller wake P99 exceeded 10 ms: {snap}"
        );
        assert_eq!(snap["queueOverflow"], 0);
        assert_eq!(snap["fullScans"], 1);
    }

    /// T20-A evidence benchmark: four independent 50 ms fences refired 50
    /// times, with the controller's fallback heartbeat set to 1 s. A fixed
    /// 120 ms tick could not meet the 50 ms cadence or keep lateness bounded;
    /// this measures the real TimerQueue + monotonic wait path.
    #[test]
    #[ignore = "T20-A timer benchmark; run explicitly with --ignored"]
    fn t20_timer_precision_50ms_x50_rounds() {
        let state: Arc<Mutex<BTreeMap<String, u64>>> = Arc::new(Mutex::new(BTreeMap::new()));
        for index in 0..4 {
            state
                .lock()
                .unwrap()
                .insert(format!("timer-{index}"), unix_ms() + 50);
        }
        let scan_state = state.clone();
        let process_state = state.clone();
        let mut harness = LoopHarness::start(
            Duration::from_millis(1_000),
            move || {
                let now = unix_ms();
                let mut map = scan_state.lock().unwrap();
                Ok(map
                    .iter_mut()
                    .map(|(id, due)| {
                        if *due <= now {
                            *due = now + 50;
                        }
                        schedule(id, Some(*due), false)
                    })
                    .collect())
            },
            move |ids| {
                let now = unix_ms();
                let mut map = process_state.lock().unwrap();
                Ok(ids
                    .iter()
                    .map(|id| {
                        let due = now + 50;
                        map.insert(id.clone(), due);
                        schedule(id, Some(due), false)
                    })
                    .collect())
            },
        );
        let snap = wait_metric(&harness.metrics, Duration::from_secs(10), |snap| {
            snap["timerFires"].as_u64().unwrap_or(0) >= 200
        });
        harness.shutdown();
        eprintln!(
            "T20_TIMER_BENCH {}",
            json!({
                "timerFires": snap["timerFires"],
                "timerEarly": snap["timerEarly"],
                "timerLateMaxUs": snap["timerLateMaxUs"],
                "timerLateP50Us": snap["timerLateP50Us"],
                "timerLateP95Us": snap["timerLateP95Us"],
                "timerLateP99Us": snap["timerLateP99Us"],
                "fallbackScans": snap["fallbackScans"],
                "fullScans": snap["fullScans"],
            })
        );
        assert!(snap["timerFires"].as_u64().unwrap() >= 200);
        assert_eq!(snap["timerEarly"], 0, "timer fired early: {snap}");
        assert!(
            snap["timerLateP99Us"].as_u64().unwrap() <= 10_000,
            "timer P99 lateness exceeded 10 ms: {snap}"
        );
        assert!(
            snap["timerFires"].as_u64().unwrap() >= 180,
            "too few timer fires"
        );
    }
}
