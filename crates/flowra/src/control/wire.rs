use crate::dispatch::{Order, Receipt, Resources};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Full-duplex control protocol. v10 replaces the request/response Poll/Batch
/// protocol (v1-v9). There is no compatibility path: a Worker that only
/// advertises older versions is rejected explicitly and never receives orders.
pub const VERSION: u16 = 10;
/// Worker heartbeat cadence. Independent of business frames and well below the
/// 3 s lease so several missed heartbeats are tolerated before isolation.
pub const HEARTBEAT_MS: u64 = 500;
/// At most one unacknowledged Dispatch instruction is in flight per session.
/// The acknowledgement is the next Result or a replayed Result after resume.
pub const MAX_INFLIGHT: usize = 1;
/// Bounded outbound queues on both sides (frames, not bytes; each frame is
/// independently capped by MAX_FRAME).
pub const OUTBOUND_CONTROL_CAPACITY: usize = 64;
pub const OUTBOUND_DISPATCH_CAPACITY: usize = 1;
pub const OUTBOUND_CAPACITY: usize = 64;
pub const INBOUND_CAPACITY: usize = 64;
/// Frames up to v4 were small control messages. v5 carries one bounded
/// plugin request or result (at most 32 KiB payload each) plus a receipt.
/// v6 also allows bounded asynchronous plugin replies on inspect_plugin.
/// 128 KiB leaves headroom for JSON escaping while staying bounded.
pub const MAX_FRAME: usize = 128 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Resume {
    pub session: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Instruction {
    pub instruction_id: String,
    pub seq: u64,
    pub orders: Vec<Order>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub urgent: bool,
    /// Coordinator wall-clock nanoseconds when the order batch is emitted.
    /// Used only for bounded local latency accounting and protocol overhead.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub sent_at_ns: u64,
}

fn is_false(value: &bool) -> bool {
    !*value
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum Message {
    Register {
        node_id: String,
        instance: String,
        min_version: u16,
        max_version: u16,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        resources: Option<Resources>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        resume: Option<Resume>,
    },
    Registered {
        version: u16,
        session: String,
        conn: String,
        lease_ms: u64,
        heartbeat_ms: u64,
        resumed: bool,
        server_seq: u64,
        worker_seq: u64,
        result_seq: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pending: Option<Instruction>,
    },
    Heartbeat {
        session: String,
        conn: String,
        seq: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        execution: Option<serde_json::Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        transfer: Option<flowra_store::transfer::TransferSample>,
    },
    HeartbeatAck {
        session: String,
        conn: String,
        seq: u64,
        server_seq: u64,
    },
    Dispatch {
        session: String,
        conn: String,
        instruction: Instruction,
    },
    Result {
        session: String,
        conn: String,
        seq: u64,
        instruction_id: String,
        receipts: Vec<Receipt>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        execution: Option<serde_json::Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        received_at_ns: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        applied_at_ns: Option<u64>,
    },
    ResultAck {
        session: String,
        conn: String,
        instruction_id: String,
        server_seq: u64,
    },
    Progress {
        session: String,
        conn: String,
        allocation: crate::dispatch::Allocation,
    },
    Rejected {
        reason: Rejection,
    },
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Rejection {
    IdentityMismatch,
    IncompatibleVersion,
    AlreadyOnline,
    InvalidHeartbeat,
    InvalidMessage,
    Backpressure,
}

pub async fn read(stream: &mut (impl AsyncRead + Unpin)) -> Result<Message, &'static str> {
    let len = stream.read_u32().await.map_err(|_| "disconnected")? as usize;
    if !(1..=MAX_FRAME).contains(&len) {
        return Err("invalid_length");
    }
    let mut bytes = vec![0; len];
    stream
        .read_exact(&mut bytes)
        .await
        .map_err(|_| "truncated_frame")?;
    serde_json::from_slice(&bytes).map_err(|_| "invalid_message")
}

pub async fn write(
    stream: &mut (impl AsyncWrite + Unpin),
    message: &Message,
) -> Result<(), &'static str> {
    let mut frame = vec![0; 4];
    serde_json::to_writer(&mut frame, message).map_err(|_| "invalid_message")?;
    let len = frame.len() - 4;
    if len > MAX_FRAME {
        return Err("invalid_length");
    }
    frame[..4].copy_from_slice(&(len as u32).to_be_bytes());
    stream.write_all(&frame).await.map_err(|_| "disconnected")?;
    stream.flush().await.map_err(|_| "disconnected")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn worker_catalog_fits_one_bounded_frame() {
        use crate::dispatch::MAX_WORKER_PLUGINS;
        let mut r: Resources = serde_json::from_value(json!({
            "slots":8,"cpuMillis":1_000_000,"memoryMiB":1_048_576,"pool":"p".repeat(64),
            "capabilities":["plugin","exchange","a".repeat(64),"b".repeat(64),"c".repeat(64),"d".repeat(64),"e".repeat(64),"f".repeat(64)],
            "exchangePeers":(0..8).map(|i|format!("{}{}", "w".repeat(63),i)).collect::<Vec<_>>(),
            "labels":(0..8).map(|i|(format!("{}{}", "k".repeat(63),i),"v".repeat(64))).collect::<std::collections::BTreeMap<_,_>>()
        })).unwrap();
        for i in 0..=MAX_WORKER_PLUGINS {
            std::sync::Arc::make_mut(&mut r.plugins).push(crate::plugin::PluginArtifact {
                id: format!("{}.{}.x", "a".repeat(63), "b".repeat(62)),
                version: format!("1.0.0-{}{:03}", "v".repeat(55), i),
                digest: "a".repeat(64),
            });
            if [16, 17, MAX_WORKER_PLUGINS].contains(&r.plugins.len()) {
                assert!(r.valid())
            }
            if r.plugins.len() == MAX_WORKER_PLUGINS {
                let register = Message::Register {
                    node_id: "w".repeat(64),
                    instance: "i".repeat(64),
                    min_version: VERSION,
                    max_version: VERSION,
                    resources: Some(r.clone()),
                    resume: None,
                };
                let encoded = serde_json::to_vec(&register).unwrap();
                assert!(encoded.len() < MAX_FRAME);
                let Message::Register {
                    resources: Some(copy),
                    ..
                } = serde_json::from_slice(&encoded).unwrap()
                else {
                    panic!()
                };
                assert_eq!(r.plugins, copy.plugins);
            }
        }
        assert!(!r.valid());
        let plugins = std::sync::Arc::make_mut(&mut r.plugins);
        plugins.pop();
        plugins[1] = plugins[0].clone();
        assert!(!r.valid());
    }

    #[test]
    fn legacy_poll_frames_are_not_part_of_the_duplex_protocol() {
        for legacy in [
            json!({"type":"poll","seq":1,"session":"s","results":[]}),
            json!({"type":"batch","seq":1,"session":"s","orders":[]}),
            json!({"type":"ack","seq":1,"session":"s"}),
        ] {
            assert!(serde_json::from_value::<Message>(legacy).is_err());
        }
    }

    #[test]
    fn control_messages_reject_data_even_inside_results() {
        let result = json!({"type":"result","session":"s","conn":"c","seq":1,
            "instruction_id":"i","receipts":[{
            "allocation":{"run_id":"r","generation":1,"unit":1},
            "outcome":{"listening":{"port":1234}}
        }]});
        assert!(serde_json::from_value::<Message>(result.clone()).is_ok());
        let mut polluted = result;
        polluted["receipts"][0]["outcome"]["listening"]["records"] = json!([1, 2, 3]);
        assert!(serde_json::from_value::<Message>(polluted).is_err());
        let mut extra = json!({"type":"result","session":"s","conn":"c","seq":1,
            "instruction_id":"i","receipts":[]});
        extra["records"] = json!([1]);
        assert!(serde_json::from_value::<Message>(extra).is_err());
    }

    #[test]
    fn control_frame_bounds_hold_for_results_and_dispatch() {
        let oversized = Message::Result {
            session: "s".into(),
            conn: "c".into(),
            seq: 1,
            instruction_id: "i".into(),
            receipts: vec![],
            execution: Some(serde_json::Value::String("x".repeat(MAX_FRAME))),
            received_at_ns: None,
            applied_at_ns: None,
        };
        let encoded = serde_json::to_vec(&oversized).unwrap();
        assert!(encoded.len() > MAX_FRAME);
    }
}
