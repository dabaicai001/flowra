use crate::dispatch::{Order, Receipt, Resources};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub const VERSION: u16 = 1;
/// Frames up to v4 were small control messages. v5 carries one bounded
/// plugin request or result (at most 32 KiB payload each) plus a receipt.
/// v6 also allows bounded asynchronous plugin replies on inspect_plugin.
/// 128 KiB leaves headroom for JSON escaping while staying bounded.
const MAX_FRAME: usize = 128 * 1024;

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
    },
    Registered {
        version: u16,
        session: String,
        lease_ms: u64,
    },
    Heartbeat {
        session: String,
        seq: u64,
    },
    Ack {
        session: String,
        seq: u64,
    },
    Poll {
        session: String,
        seq: u64,
        results: Vec<Receipt>,
    },
    Batch {
        session: String,
        seq: u64,
        orders: Vec<Order>,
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
    fn control_messages_reject_data_even_inside_exchange_receipts() {
        let mut poll = json!({"type":"poll","seq":1,"session":"s","results":[{
            "allocation":{"run_id":"r","generation":1,"unit":1},
            "outcome":{"listening":{"port":1234}}
        }]});
        assert!(serde_json::from_value::<Message>(poll.clone()).is_ok());
        poll["results"][0]["outcome"]["listening"]["records"] = json!([1, 2, 3]);
        assert!(serde_json::from_value::<Message>(poll).is_err());
        for message in [
            json!({"type":"poll","seq":1,"session":"s","results":[],"records":[1]}),
            json!({"type":"batch","seq":1,"session":"s","orders":[],"payload":[1]}),
            json!({"type":"data","records":[1]}),
        ] {
            assert!(serde_json::from_value::<Message>(message).is_err());
        }
    }
}
