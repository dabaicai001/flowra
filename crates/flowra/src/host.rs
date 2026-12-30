//! Worker host resource sampling for the cluster/Worker status page (T04).
//!
//! The Worker samples its own host and attaches the latest bounded sample to
//! the `execution` snapshot carried by the existing v10 heartbeat. The
//! Coordinator never infers host usage from reservation accounting and never
//! fabricates a missing sample: absent metrics stay absent (`null`) so the
//! page can render "暂无数据" instead of a misleading zero.
//!
//! Sampling is deliberately coarse (every 2 s) and bounded so the heartbeat
//! frame and the per-node Coordinator ring stay small.

use serde_json::{Map, Value, json};
use std::time::Instant;
use sysinfo::{Disks, Networks, System};

pub(crate) const SAMPLE_INTERVAL_MS: u64 = 2_000;

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

fn finite(value: f64) -> Option<f64> {
    if value.is_finite() && value >= 0.0 {
        Some((value * 100.0).round() / 100.0)
    } else {
        None
    }
}

/// Non-secret OS description. No host name, user name, addresses or paths are
/// included; only the runtime platform labels.
pub(crate) fn system_info() -> Value {
    let mut info = Map::new();
    if let Ok(name) = System::name() {
        info.insert("os".into(), json!(name));
    }
    if let Ok(version) = System::os_version() {
        info.insert("osVersion".into(), json!(version));
    }
    if let Ok(kernel) = System::kernel_version() {
        info.insert("kernelVersion".into(), json!(kernel));
    }
    Value::Object(info)
}

pub(crate) struct HostSampler {
    system: System,
    disks: Option<Disks>,
    networks: Option<Networks>,
    started: Instant,
    last_sample_ms: u64,
    cached: Option<Value>,
    last_net: Option<(u64, u64, u64)>,
}

impl HostSampler {
    pub(crate) fn new() -> Option<Self> {
        let mut system = System::new().ok()?;
        system.refresh_memory();
        system.refresh_cpu_usage();
        let mut disks = Disks::new_with_refreshed_list().ok();
        if let Some(disks) = disks.as_mut() {
            disks.refresh(true);
        }
        let mut networks = Networks::new_with_refreshed_list().ok();
        if let Some(networks) = networks.as_mut() {
            networks.refresh(true);
        }
        let now = now_ms();
        let last_net = networks.as_ref().map(|networks| {
            let (rx, tx) = network_totals(networks);
            (rx, tx, now)
        });
        Some(Self {
            system,
            disks,
            networks,
            started: Instant::now(),
            last_sample_ms: now,
            cached: None,
            last_net,
        })
    }

    /// Return the latest sample, refreshing at most once per interval. A
    /// caller before the first interval receives `None`; the Coordinator then
    /// has no sample to record and the UI shows "暂无数据".
    pub(crate) fn sample(&mut self) -> Option<Value> {
        let now = now_ms();
        if now.saturating_sub(self.last_sample_ms) < SAMPLE_INTERVAL_MS {
            return self.cached.clone();
        }
        let elapsed_ms = now.saturating_sub(self.last_sample_ms).max(1);
        if self.started.elapsed().as_millis() < 200 {
            return self.cached.clone();
        }
        self.last_sample_ms = now;
        self.system.refresh_memory();
        self.system.refresh_cpu_usage();
        if let Some(disks) = self.disks.as_mut() {
            disks.refresh(true);
        }
        if let Some(networks) = self.networks.as_mut() {
            networks.refresh(true);
        }
        let cpu = finite(f64::from(self.system.global_cpu_usage()));
        let memory_total = self.system.total_memory();
        let memory_used = self.system.used_memory();
        let memory = (memory_total > 0).then_some((memory_used, memory_total));
        let disk = self.disks.as_ref().and_then(|disks| {
            let mut total = 0u64;
            let mut available = 0u64;
            let mut found = false;
            for disk in disks {
                let space = disk.total_space();
                if space == 0 {
                    continue;
                }
                found = true;
                total = total.saturating_add(space);
                available = available.saturating_add(disk.available_space().min(space));
            }
            found.then_some((total.saturating_sub(available), total))
        });
        let network = self.networks.as_ref().map(|networks| {
            let (rx, tx) = network_totals(networks);
            let (rx_rate, tx_rate) = match self.last_net {
                Some((prev_rx, prev_tx, prev_at)) if prev_at > 0 && now > prev_at => {
                    let elapsed = now.saturating_sub(prev_at);
                    (
                        Some(rx.saturating_sub(prev_rx).saturating_mul(1000) / elapsed.max(1)),
                        Some(tx.saturating_sub(prev_tx).saturating_mul(1000) / elapsed.max(1)),
                    )
                }
                _ => (None, None),
            };
            self.last_net = Some((rx, tx, now));
            (rx, tx, rx_rate, tx_rate)
        });
        let _ = elapsed_ms;
        let sample = json!({
            "sampledAtMs": now,
            "cpuPercent": cpu,
            "memoryUsedBytes": memory.map(|(used, _)| used),
            "memoryTotalBytes": memory.map(|(_, total)| total),
            "diskUsedBytes": disk.map(|(used, _)| used),
            "diskTotalBytes": disk.map(|(_, total)| total),
            "networkRxBytesTotal": network.map(|(rx, _, _, _)| rx),
            "networkTxBytesTotal": network.map(|(_, tx, _, _)| tx),
            "networkRxBytesPerSec": network.and_then(|(_, _, rx, _)| rx),
            "networkTxBytesPerSec": network.and_then(|(_, _, _, tx)| tx),
        });
        self.cached = Some(sample.clone());
        Some(sample)
    }
}

fn network_totals(networks: &Networks) -> (u64, u64) {
    let mut rx = 0u64;
    let mut tx = 0u64;
    for (_, data) in networks {
        rx = rx.saturating_add(data.total_received());
        tx = tx.saturating_add(data.total_transmitted());
    }
    (rx, tx)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_sample_is_deferred_then_contains_bounded_real_fields() {
        let mut sampler = HostSampler::new().expect("host sampler");
        assert!(sampler.sample().is_none(), "no sample before the interval");
        sampler.last_sample_ms = sampler.last_sample_ms.saturating_sub(SAMPLE_INTERVAL_MS);
        sampler.started = Instant::now() - std::time::Duration::from_millis(50);
        // The interval gate and the 200 ms CPU warm-up are both enforced by the
        // production sampler; here we only assert that a produced sample has
        // the fixed bounded key set and no invented values for failures.
        sampler.started = Instant::now() - std::time::Duration::from_millis(250);
        let sample = sampler.sample().expect("sample after interval");
        let keys: Vec<&str> = sample
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(
            keys,
            vec![
                "cpuPercent",
                "diskTotalBytes",
                "diskUsedBytes",
                "memoryTotalBytes",
                "memoryUsedBytes",
                "networkRxBytesPerSec",
                "networkRxBytesTotal",
                "networkTxBytesPerSec",
                "networkTxBytesTotal",
                "sampledAtMs",
            ]
        );
        assert!(
            sample["sampledAtMs"]
                .as_u64()
                .is_some_and(|value| value > 0)
        );
        assert!(
            sample["memoryTotalBytes"]
                .as_u64()
                .is_some_and(|value| value > 0)
        );
        assert!(sample["cpuPercent"].is_number());
    }
}
