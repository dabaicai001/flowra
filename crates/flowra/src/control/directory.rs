//! Bounded Coordinator-side directory of Workers seen on the control plane.
//!
//! The v10 control protocol only keeps live leases in memory. The Worker
//! detail page (T04) also needs to explain a Worker that has just gone
//! offline and show the last reported state without inventing data. This
//! module keeps a bounded, wall-clock record of registration, leases and
//! reported host samples. It is an observability projection only: scheduling,
//! fences and leases are still decided by the live `Online` map and the
//! persistent job store.

use serde::Serialize;
use serde_json::{Value, json};
use std::collections::{BTreeMap, VecDeque};

pub(crate) const MAX_NODE_RECORDS: usize = 128;
pub(crate) const MAX_NODE_SAMPLES: usize = 120;
pub(crate) const MAX_NODE_LIFECYCLE: usize = 32;

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct NodeRecord {
    pub id: String,
    pub instance: String,
    pub session: String,
    pub seq: u64,
    pub online: bool,
    pub first_seen_at_ms: u64,
    pub online_since_at_ms: u64,
    pub last_seen_at_ms: u64,
    pub last_heartbeat_at_ms: u64,
    pub last_offline_at_ms: Option<u64>,
    pub lease_ms: u64,
    pub protocol_min: u16,
    pub protocol_max: u16,
    pub worker_version: Option<String>,
    pub host_metrics: Option<bool>,
    pub resources: Option<Value>,
    pub execution: Option<Value>,
    pub samples: VecDeque<Value>,
    pub lifecycle: VecDeque<Value>,
    pub session_count: u64,
    pub resume_count: u64,
    pub disconnect_count: u64,
    pub last_disconnect_reason: Option<String>,
    /// Wall-clock estimate of the lease expiry based on the last observed
    /// heartbeat/result. Scheduling still uses the monotonic lease in `Online`.
    pub lease_expires_at_ms: u64,
    #[serde(skip)]
    pub(crate) conn: String,
}

impl NodeRecord {
    fn new(id: &str, now_ms: u64, lease_ms: u64) -> Self {
        Self {
            id: id.to_owned(),
            instance: String::new(),
            session: String::new(),
            seq: 0,
            online: false,
            first_seen_at_ms: now_ms,
            online_since_at_ms: now_ms,
            last_seen_at_ms: now_ms,
            last_heartbeat_at_ms: now_ms,
            last_offline_at_ms: None,
            lease_ms,
            protocol_min: 0,
            protocol_max: 0,
            worker_version: None,
            host_metrics: None,
            resources: None,
            execution: None,
            samples: VecDeque::new(),
            lifecycle: VecDeque::new(),
            session_count: 0,
            resume_count: 0,
            disconnect_count: 0,
            last_disconnect_reason: None,
            lease_expires_at_ms: now_ms,
            conn: String::new(),
        }
    }
}

#[derive(Default)]
pub(crate) struct NodeDirectory {
    records: BTreeMap<String, NodeRecord>,
}

impl NodeDirectory {
    pub(crate) fn records(&self) -> &BTreeMap<String, NodeRecord> {
        &self.records
    }

    pub(crate) fn get(&self, id: &str) -> Option<&NodeRecord> {
        self.records.get(id)
    }

    pub(crate) fn observe_protocol(&mut self, id: &str, min: u16, max: u16) {
        if let Some(record) = self.records.get_mut(id) {
            record.protocol_min = min;
            record.protocol_max = max;
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn register(
        &mut self,
        id: &str,
        instance: &str,
        session: &str,
        conn: &str,
        resources: Option<Value>,
        execution: Option<&Value>,
        protocol_min: u16,
        protocol_max: u16,
        lease_ms: u64,
        now_ms: u64,
    ) {
        let existing = self.records.contains_key(id);
        if !existing {
            self.records
                .insert(id.to_owned(), NodeRecord::new(id, now_ms, lease_ms));
        }
        let Some(record) = self.records.get_mut(id) else {
            return;
        };
        let new_session = record.session != session || record.session.is_empty();
        let was_offline = !record.online;
        record.instance = instance.to_owned();
        record.session = session.to_owned();
        record.conn = conn.to_owned();
        record.online = true;
        record.lease_ms = lease_ms;
        record.protocol_min = protocol_min;
        record.protocol_max = protocol_max;
        record.last_seen_at_ms = now_ms;
        record.lease_expires_at_ms = now_ms.saturating_add(lease_ms);
        record.resources = resources;
        if new_session {
            record.session_count = record.session_count.saturating_add(1);
            record.online_since_at_ms = now_ms;
            record.seq = 0;
            record.last_heartbeat_at_ms = now_ms;
        } else if was_offline {
            record.online_since_at_ms = now_ms;
        }
        if let Some(execution) = execution {
            observe_execution(record, execution);
        }
        let detail = if new_session {
            "Worker 注册为新会话"
        } else {
            "Worker 重新注册"
        };
        push_lifecycle(record, now_ms, "registered", detail);
        self.evict();
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn resume(
        &mut self,
        id: &str,
        instance: &str,
        session: &str,
        conn: &str,
        resources: Option<Value>,
        execution: Option<&Value>,
        lease_ms: u64,
        now_ms: u64,
    ) {
        if self
            .records
            .get(id)
            .is_none_or(|record| record.session != session)
        {
            self.register(
                id, instance, session, conn, resources, execution, 0, 0, lease_ms, now_ms,
            );
            return;
        }
        let Some(record) = self.records.get_mut(id) else {
            return;
        };
        record.instance = instance.to_owned();
        record.conn = conn.to_owned();
        record.online = true;
        record.lease_ms = lease_ms;
        record.resume_count = record.resume_count.saturating_add(1);
        record.last_seen_at_ms = now_ms;
        record.lease_expires_at_ms = now_ms.saturating_add(lease_ms);
        if let Some(resources) = resources {
            record.resources = Some(resources);
        }
        if let Some(execution) = execution {
            observe_execution(record, execution);
        }
        push_lifecycle(record, now_ms, "resumed", "同一会话恢复连接");
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn heartbeat(
        &mut self,
        id: &str,
        session: &str,
        conn: &str,
        seq: u64,
        execution: Option<&Value>,
        lease_ms: u64,
        now_ms: u64,
    ) {
        let Some(record) = self.records.get_mut(id) else {
            return;
        };
        if record.session != session || record.conn != conn {
            return;
        }
        if !record.online {
            record.online = true;
            record.online_since_at_ms = now_ms;
        }
        record.seq = seq;
        record.last_seen_at_ms = now_ms;
        record.last_heartbeat_at_ms = now_ms;
        record.lease_expires_at_ms = now_ms.saturating_add(lease_ms);
        if let Some(execution) = execution {
            observe_execution(record, execution);
        }
    }

    /// Record a Result frame, which also renews the lease without advancing
    /// the heartbeat sequence.
    pub(crate) fn activity(
        &mut self,
        id: &str,
        session: &str,
        conn: &str,
        execution: Option<&Value>,
        lease_ms: u64,
        now_ms: u64,
    ) {
        let Some(record) = self.records.get_mut(id) else {
            return;
        };
        if record.session != session || record.conn != conn {
            return;
        }
        record.last_seen_at_ms = now_ms;
        record.lease_expires_at_ms = now_ms.saturating_add(lease_ms);
        if let Some(execution) = execution {
            observe_execution(record, execution);
        }
    }

    pub(crate) fn disconnect(&mut self, id: &str, session: &str, conn: &str, now_ms: u64) {
        let Some(record) = self.records.get_mut(id) else {
            return;
        };
        if record.session != session || record.conn != conn {
            // A resumed session replaces the connection token; the old stream
            // closing must not mark the new connection offline.
            return;
        }
        if record.online {
            record.online = false;
            record.last_offline_at_ms = Some(now_ms);
            record.disconnect_count = record.disconnect_count.saturating_add(1);
            push_lifecycle(record, now_ms, "disconnected", "控制连接结束或租约失效");
        }
    }

    fn evict(&mut self) {
        while self.records.len() > MAX_NODE_RECORDS {
            let oldest = self
                .records
                .iter()
                .filter(|(_, record)| !record.online)
                .min_by_key(|(_, record)| record.last_seen_at_ms)
                .map(|(id, _)| id.clone());
            match oldest {
                Some(id) => {
                    self.records.remove(&id);
                }
                None => break,
            }
        }
    }
}

fn push_lifecycle(record: &mut NodeRecord, now_ms: u64, kind: &str, detail: &str) {
    if record.lifecycle.len() >= MAX_NODE_LIFECYCLE {
        record.lifecycle.pop_front();
    }
    record.lifecycle.push_back(json!({
        "atMs": now_ms,
        "kind": kind,
        "session": record.session,
        "detail": detail,
    }));
}

fn bounded_text(value: &str, max: usize) -> Option<String> {
    let trimmed = value.trim();
    if trimmed.is_empty() || trimmed.len() > max {
        return None;
    }
    if !trimmed
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_' | '+'))
    {
        return None;
    }
    Some(trimmed.to_owned())
}

fn observe_execution(record: &mut NodeRecord, execution: &Value) {
    let Some(object) = execution.as_object() else {
        return;
    };
    if object.is_empty() {
        return;
    }
    if let Some(agent) = object.get("agent").and_then(Value::as_object) {
        if let Some(version) = agent
            .get("version")
            .and_then(Value::as_str)
            .and_then(|value| bounded_text(value, 64))
        {
            record.worker_version = Some(version);
        }
        if let Some(protocol) = agent.get("protocol").and_then(Value::as_u64)
            && let Ok(protocol) = u16::try_from(protocol)
        {
            if record.protocol_min == 0 {
                record.protocol_min = protocol;
            }
            if record.protocol_max == 0 {
                record.protocol_max = protocol;
            }
        }
        if let Some(enabled) = agent.get("hostMetrics").and_then(Value::as_bool) {
            record.host_metrics = Some(enabled);
        }
    }
    if let Some(sample) = object.get("host").and_then(sanitize_host_sample) {
        let sampled_at = sample["sampledAtMs"].as_u64().unwrap_or(0);
        let newer = record
            .samples
            .back()
            .and_then(|last| last["sampledAtMs"].as_u64())
            .is_none_or(|last| sampled_at > last);
        if newer {
            record.samples.push_back(sample);
            while record.samples.len() > MAX_NODE_SAMPLES {
                record.samples.pop_front();
            }
        }
    }
    // Keep only a bounded execution snapshot. Executions are generated by a
    // trusted Worker, but the API response size must still be bounded.
    if execution.to_string().len() <= 32 * 1024 {
        record.execution = Some(execution.clone());
    }
}

/// Whitelist the numeric sample fields. Unknown fields, strings and nested
/// objects are ignored so a Worker cannot turn the directory into a data
/// exfiltration or response-amplification channel.
pub(crate) fn sanitize_host_sample(value: &Value) -> Option<Value> {
    let object = value.as_object()?;
    let sampled_at = object.get("sampledAtMs")?.as_u64()?;
    if sampled_at == 0 {
        return None;
    }
    let number = |key: &str| object.get(key).and_then(Value::as_u64);
    let cpu = object
        .get("cpuPercent")
        .and_then(Value::as_f64)
        .filter(|value| value.is_finite() && (0.0..=100.0).contains(value))
        .map(|value| (value * 100.0).round() / 100.0);
    let memory_used = number("memoryUsedBytes");
    let memory_total = number("memoryTotalBytes");
    let disk_used = number("diskUsedBytes");
    let disk_total = number("diskTotalBytes");
    let net_rx_total = number("networkRxBytesTotal");
    let net_tx_total = number("networkTxBytesTotal");
    let net_rx_rate = number("networkRxBytesPerSec");
    let net_tx_rate = number("networkTxBytesPerSec");
    let has_metric = cpu.is_some()
        || memory_used.is_some()
        || memory_total.is_some()
        || disk_used.is_some()
        || disk_total.is_some()
        || net_rx_total.is_some()
        || net_tx_total.is_some()
        || net_rx_rate.is_some()
        || net_tx_rate.is_some();
    if !has_metric {
        return None;
    }
    Some(json!({
        "sampledAtMs": sampled_at,
        "cpuPercent": cpu,
        "memoryUsedBytes": memory_used,
        "memoryTotalBytes": memory_total,
        "diskUsedBytes": disk_used,
        "diskTotalBytes": disk_total,
        "networkRxBytesTotal": net_rx_total,
        "networkTxBytesTotal": net_tx_total,
        "networkRxBytesPerSec": net_rx_rate,
        "networkTxBytesPerSec": net_tx_rate,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn directory_bounds_samples_and_keeps_offline_last_seen() {
        let mut directory = NodeDirectory::default();
        directory.register(
            "worker-a",
            "instance-a",
            "session-a",
            "conn-a",
            Some(json!({"slots": 2})),
            None,
            10,
            10,
            3_000,
            1_000,
        );
        assert!(directory.get("worker-a").unwrap().online);
        for index in 1..=(MAX_NODE_SAMPLES as u64 + 5) {
            let execution = json!({
                "agent": {"version": "0.1.0-dev", "protocol": 10, "hostMetrics": true},
                "host": {
                    "sampledAtMs": 1_000 + index * 2_000,
                    "cpuPercent": 12.5,
                    "memoryUsedBytes": 100,
                    "memoryTotalBytes": 200,
                    "secret": "must not be copied",
                }
            });
            directory.heartbeat(
                "worker-a",
                "session-a",
                "conn-a",
                index,
                Some(&execution),
                3_000,
                1_000 + index * 500,
            );
        }
        let record = directory.get("worker-a").unwrap();
        assert_eq!(record.samples.len(), MAX_NODE_SAMPLES);
        assert_eq!(record.worker_version.as_deref(), Some("0.1.0-dev"));
        assert_eq!(
            record.last_heartbeat_at_ms,
            1_000 + (MAX_NODE_SAMPLES as u64 + 5) * 500
        );
        assert!(record.execution.as_ref().unwrap().get("agent").is_some());
        assert!(record.samples.back().unwrap().get("secret").is_none());

        directory.disconnect("worker-a", "session-a", "conn-a", 50_000);
        let record = directory.get("worker-a").unwrap();
        assert!(!record.online);
        assert_eq!(record.last_offline_at_ms, Some(50_000));
        let lifecycle: Vec<&str> = record
            .lifecycle
            .iter()
            .map(|event| event["kind"].as_str().unwrap_or_default())
            .collect();
        assert_eq!(lifecycle, vec!["registered", "disconnected"]);
    }

    #[test]
    fn resumed_connection_ignores_the_old_stream_close() {
        let mut directory = NodeDirectory::default();
        directory.register(
            "worker-a", "inst", "session", "conn-old", None, None, 10, 10, 3_000, 100,
        );
        directory.resume(
            "worker-a", "inst", "session", "conn-new", None, None, 3_000, 200,
        );
        directory.disconnect("worker-a", "session", "conn-old", 300);
        assert!(directory.get("worker-a").unwrap().online);
        directory.disconnect("worker-a", "session", "conn-new", 400);
        assert!(!directory.get("worker-a").unwrap().online);
        assert_eq!(directory.get("worker-a").unwrap().resume_count, 1);
    }

    #[test]
    fn malformed_host_samples_are_dropped_instead_of_invented() {
        assert!(sanitize_host_sample(&json!({"sampledAtMs": 1, "cpuPercent": "99"})).is_none());
        assert!(sanitize_host_sample(&json!({"cpuPercent": 10})).is_none());
        let sample = sanitize_host_sample(&json!({
            "sampledAtMs": 5,
            "cpuPercent": 101,
            "memoryUsedBytes": 10,
            "memoryTotalBytes": 20,
        }))
        .unwrap();
        assert!(sample["cpuPercent"].is_null());
        assert_eq!(sample["memoryUsedBytes"], 10);
    }
}
