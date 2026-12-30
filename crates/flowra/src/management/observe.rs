//! Bounded read-only projection. No exporter callbacks, network sinks or free-form labels.
use super::{server::ApiError, store::Store, sync};
use crate::{
    Role,
    runtime::{Runtime, unix_ms},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{collections::BTreeSet, fmt::Write};

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Input {
    #[serde(default)]
    sync_ids: Vec<String>,
}

fn parse(input: &Value) -> Result<Vec<String>, ApiError> {
    let Input { sync_ids } =
        serde_json::from_value(input.clone()).map_err(|_| ApiError::invalid("invalid_input"))?;
    if sync_ids.len() > 16
        || sync_ids.iter().any(|s| !crate::config::valid_id(s))
        || sync_ids.iter().collect::<BTreeSet<_>>().len() != sync_ids.len()
    {
        return Err(ApiError::invalid("invalid_sync_ids"));
    }
    Ok(sync_ids)
}

struct Sample {
    lines: String,
    labels: String,
}

impl Sample {
    fn gauge(&mut self, name: &str, value: impl std::fmt::Display) {
        writeln!(&mut self.lines, "flowra_{name}{{{}}} {value}", self.labels).unwrap();
    }

    fn fields(&mut self, value: &Value, fields: &[(&str, &str)]) {
        for (key, name) in fields {
            if let Some(v) = value[key].as_number() {
                self.gauge(name, v);
            }
        }
    }

    fn sync(&mut self, id: &str, item: &Value, now: u64) -> Value {
        let start = self.labels.len();
        write!(&mut self.labels, ",sync=\"{id}\"").unwrap();
        let p = &item["progress"];
        let lag = &p["lag"];
        let cp = &p["checkpoint"];
        let lifecycle = &item["lifecycle"];
        let err = &p["lastError"];
        let failed = item["status"] == "failed";
        let pending = cp["pendingOutput"] == true;
        let code = err["code"].as_str().unwrap_or_default();
        self.gauge("sync_failed", u8::from(failed));
        self.gauge(
            "sync_gap",
            u8::from(failed && code.starts_with("binlog_gap")),
        );
        self.gauge("sync_commit_failed", u8::from(failed && pending));
        self.gauge(
            "sync_checkpoint_failed",
            u8::from(failed && code.contains("checkpoint")),
        );
        self.gauge(
            "sync_resource_exhausted",
            u8::from(
                failed
                    && (code.contains("resource")
                        || code.contains("quota")
                        || code.contains("memory_limit")),
            ),
        );
        if let Some(w) = lifecycle["warning"].as_bool() {
            self.gauge("sync_capacity_warning", u8::from(w));
        }
        self.fields(
            &lifecycle["usage"],
            &[
                ("items", "sync_staging_items"),
                ("bytes", "sync_staging_bytes"),
                ("maxBytes", "sync_staging_limit_bytes"),
                ("maxItems", "sync_staging_limit_items"),
            ],
        );
        self.fields(
            &p["applied"],
            &[
                ("rows", "sync_applied_rows_total"),
                ("seq", "sync_applied_sequence"),
            ],
        );
        self.fields(&p["incremental"], &[("changes", "sync_changes_total")]);
        self.fields(cp, &[("checkpointId", "sync_checkpoint")]);
        self.gauge("sync_pending_output", u8::from(pending));
        self.fields(
            lag,
            &[
                ("backlogChanges", "sync_pending_changes"),
                ("endToEndLagMs", "sync_batch_ack_milliseconds"),
                ("sourceToAckMs", "sync_source_to_ack_milliseconds"),
                ("sourceGapBytes", "sync_source_gap_bytes"),
            ],
        );
        self.gauge("sync_clock_invalid", u8::from(lag["clockInvalid"] == true));
        if let Some(age) = p["source"]["finishedAtMs"]
            .as_u64()
            .and_then(|t| now.checked_sub(t))
        {
            self.gauge("sync_poll_age_seconds", age / 1000);
        }
        self.gauge("sync_running", u8::from(item["status"] == "running"));
        self.labels.truncate(start);
        // Keep high-cardinality fields out of metric labels and never include error text,
        // payloads, connection profiles or connector-controlled error codes.
        json!({"syncId":id,"revision":item["revision"],"generation":p["generation"],
            "jobId":p["activeJobId"].as_str().or_else(||err["jobId"].as_str()),
            "runId":cp["runId"],"checkpointId":cp["checkpointId"],"pendingOutput":pending,
            "failed":failed})
    }
}

pub(super) fn snapshot(
    runtime: &Runtime,
    store: &Store,
    api: &Value,
    input: &Value,
) -> Result<Value, ApiError> {
    let ids = parse(input)?;
    if runtime.role != Role::Coordinator && !ids.is_empty() {
        return Err(ApiError::invalid("coordinator_only"));
    }
    let health = runtime.health_snapshot();
    let node = &runtime.node_id;
    if !crate::config::valid_id(node) {
        return Err(ApiError::failed("invalid_node_id"));
    }
    let now = unix_ms();
    let live = health["event"] == "health";
    let ctl = &api["controller"];
    let mut s = Sample {
        labels: format!("node=\"{node}\""),
        lines: String::new(),
    };
    s.gauge("sample_timestamp_seconds", now / 1000);
    if let Some(stats) = store.audit_stats().map_err(ApiError::failed)? {
        s.fields(
            &stats,
            &[
                ("events", "audit_events"),
                ("archived", "audit_archived"),
                ("hot", "audit_hot"),
                ("capacity", "audit_capacity"),
                ("eligible", "audit_eligible"),
                ("dryRun", "audit_dry_run"),
                ("warning", "audit_warning"),
            ],
        );
    }
    s.fields(
        api,
        &[
            ("requests", "api_requests_total"),
            ("rejectedBusy", "api_rejected_total"),
            ("deadlineExceeded", "api_timeouts_total"),
            ("inFlight", "api_in_flight"),
            ("queueCapacity", "api_queue_capacity"),
        ],
    );
    let ready = live
        && match runtime.role {
            Role::Coordinator => {
                s.fields(&health["leadership"], &[("epoch", "leader_epoch")]);
                s.fields(
                    ctl,
                    &[
                        ("ticks", "controller_ticks_total"),
                        ("errors", "controller_errors_total"),
                        ("lastTickDurationMs", "controller_tick_milliseconds"),
                        ("scanUs", "metadata_scan_microseconds"),
                        ("scanErrors", "metadata_scan_errors_total"),
                        ("sleeps", "controller_sleeps_total"),
                        ("wakeups", "controller_wakeups_total"),
                        ("timeouts", "controller_timeouts_total"),
                        ("fullScans", "controller_full_scans_total"),
                        ("fallbackScans", "controller_fallback_scans_total"),
                        ("fallbackRecords", "controller_fallback_records_total"),
                        ("targetedBatches", "controller_targeted_batches_total"),
                        ("targetedRecords", "controller_targeted_records_total"),
                        ("timerFires", "controller_timer_fires_total"),
                        ("timerEarly", "controller_timer_early_total"),
                        ("timerLateUs", "controller_timer_late_microseconds"),
                        ("timerLateMaxUs", "controller_timer_late_max_microseconds"),
                        ("timerLateP50Us", "controller_timer_late_p50_microseconds"),
                        ("timerLateP95Us", "controller_timer_late_p95_microseconds"),
                        ("timerLateP99Us", "controller_timer_late_p99_microseconds"),
                        ("idleRounds", "controller_idle_rounds_total"),
                        ("idleSleeps", "controller_idle_sleeps_total"),
                        ("idleSleepMs", "controller_idle_sleep_milliseconds"),
                        ("queueCapacity", "controller_wake_queue_capacity"),
                        ("queueDepth", "controller_wake_queue_depth"),
                        ("queueOverflow", "controller_wake_queue_overflow_total"),
                        ("wakeSignals", "controller_wake_signals_total"),
                        ("wakeIdsQueued", "controller_wake_ids_queued_total"),
                        ("wakeIdsDeduped", "controller_wake_ids_deduped_total"),
                        ("wakeIdsDropped", "controller_wake_ids_dropped_total"),
                        (
                            "jobTerminalWakeCount",
                            "controller_job_terminal_wake_count_total",
                        ),
                        (
                            "jobTerminalWakeP50Us",
                            "controller_job_terminal_wake_p50_microseconds",
                        ),
                        (
                            "jobTerminalWakeP95Us",
                            "controller_job_terminal_wake_p95_microseconds",
                        ),
                        (
                            "jobTerminalWakeP99Us",
                            "controller_job_terminal_wake_p99_microseconds",
                        ),
                    ],
                );
                let workers = health["workers"].as_object().map_or(0, |w| w.len());
                s.gauge("workers", workers);
                let age = ctl["lastTickAtMs"]
                    .as_u64()
                    .and_then(|t| now.checked_sub(t));
                workers > 0
                    && ctl["running"] == true
                    && ctl["scanFailed"] == false
                    && age.is_some_and(|a| a <= 15_000)
            }
            Role::Worker => {
                s.fields(
                    &health["transfer"],
                    &[
                        ("backpressure", "transfer_backpressure_total"),
                        ("failures", "transfer_failures_total"),
                        ("inFlightBytes", "transfer_in_flight_bytes"),
                        ("peakInFlightBytes", "transfer_peak_in_flight_bytes"),
                        ("remoteBytes", "transfer_remote_bytes_total"),
                    ],
                );
                let execution = &health["lease"]["execution"];
                s.fields(
                    &execution["reserved"],
                    &[
                        ("slots", "reserved_slots"),
                        ("cpuMillis", "reserved_millicores"),
                        ("memoryMiB", "reserved_memory_mib"),
                    ],
                );
                s.fields(
                    &execution["capacity"],
                    &[
                        ("slots", "capacity_slots"),
                        ("cpuMillis", "capacity_millicores"),
                        ("memoryMiB", "capacity_memory_mib"),
                    ],
                );
                health["registered"] == true
            }
        };
    s.gauge("live", u8::from(live));
    s.gauge("ready", u8::from(ready));
    let mut traces = Vec::new();
    for id in ids {
        let item = sync::observation(store, &id)?;
        traces.push(s.sync(&id, &item, now));
    }
    Ok(
        json!({"live":live,"ready":ready,"nodeId":node,"sampledAtMs":now,
        "prometheus":s.lines,"traces":traces}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reject_unbounded_or_injected_labels() {
        for input in [
            json!({"syncIds":["a","a"]}),
            json!({"syncIds":["a\"\n"]}),
            json!({"syncIds":(0..17).map(|i|i.to_string()).collect::<Vec<_>>()}),
            json!({"extra":true}),
        ] {
            assert!(parse(&input).is_err());
        }
    }

    #[test]
    fn absent_samples_and_private_text_stay_out() {
        let mut s = Sample {
            lines: String::new(),
            labels: "node=\"n\"".into(),
        };
        let trace=s.sync("a",&json!({"status":"failed","progress":{"source":{"finishedAtMs":201},
            "lastError":{"code":"binlog_gap","message":"private"},"checkpoint":{"pendingOutput":true}}}),200);
        assert!(
            s.lines
                .contains("flowra_sync_gap{node=\"n\",sync=\"a\"} 1\n")
        );
        assert!(
            s.lines
                .contains("flowra_sync_commit_failed{node=\"n\",sync=\"a\"} 1\n")
        );
        assert!(!s.lines.contains("age_seconds") && !s.lines.contains("ack_milliseconds"));
        assert!(!s.lines.contains("private") && !trace.to_string().contains("private"));
    }
}
