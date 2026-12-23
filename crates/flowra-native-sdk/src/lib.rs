//! Flowra native plugin SDK: resident Rust plugin processes.
//!
//! Unlike the sandboxed pure-compute WASM SDK, trusted Rust connectors
//! (`source` and `sink`) run as long-lived native executables. The Worker
//! starts one process per job/session, attaches OS resource quotas before
//! sending work, and exchanges length-prefixed JSON frames over stdin/stdout.
//! A single process can handle many batches in sequence, so connections and
//! buffers can be reused for the whole job instead of paying interpreter
//! startup or reconnecting for every batch.

pub use flowra_plugin_sdk::PluginError;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::io::{Read, Write};

/// Version carried inside every native frame.
pub const API_VERSION: &str = "native-v1";
/// Hard ceiling for one encoded request or response frame.
pub const MAX_FRAME_BYTES: usize = 4 * 1024 * 1024;
/// Length prefix is a big-endian u32 byte count.
pub const FRAME_HEADER_BYTES: usize = 4;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct NativeRequest {
    pub api_version: String,
    pub id: u64,
    pub operation: String,
    #[serde(default)]
    pub config: Value,
    #[serde(default)]
    pub input: Value,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct NativeResponse {
    pub id: u64,
    pub api_version: String,
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<PluginError>,
}

impl NativeResponse {
    pub fn success(id: u64, result: Value) -> Self {
        Self {
            id,
            api_version: API_VERSION.to_owned(),
            ok: true,
            result: Some(result),
            error: None,
        }
    }

    pub fn failure(id: u64, error: PluginError) -> Self {
        Self {
            id,
            api_version: API_VERSION.to_owned(),
            ok: false,
            result: None,
            error: Some(error),
        }
    }
}

/// Frame-level failure. Protocol violations are bounded and never allocate
/// based on an unchecked length prefix.
pub fn read_frame<R: Read>(reader: &mut R) -> Result<Option<Vec<u8>>, PluginError> {
    let mut header = [0_u8; FRAME_HEADER_BYTES];
    let mut filled = 0;
    while filled < header.len() {
        match reader.read(&mut header[filled..]) {
            Ok(0) if filled == 0 => return Ok(None),
            Ok(0) => return Err(PluginError::new("incomplete_frame")),
            Ok(count) => filled += count,
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => return Err(PluginError::new("frame_io_error")),
        }
    }
    let length = u32::from_be_bytes(header) as usize;
    if length == 0 {
        return Err(PluginError::new("empty_frame"));
    }
    if length > MAX_FRAME_BYTES {
        return Err(PluginError::new("frame_too_large"));
    }
    let mut payload = vec![0_u8; length];
    reader
        .read_exact(&mut payload)
        .map_err(|_| PluginError::new("incomplete_frame"))?;
    Ok(Some(payload))
}

pub fn write_frame<W: Write>(writer: &mut W, payload: &[u8]) -> Result<(), PluginError> {
    if payload.is_empty() {
        return Err(PluginError::new("empty_frame"));
    }
    if payload.len() > MAX_FRAME_BYTES {
        return Err(PluginError::new("frame_too_large"));
    }
    writer
        .write_all(&(payload.len() as u32).to_be_bytes())
        .and_then(|_| writer.write_all(payload))
        .and_then(|_| writer.flush())
        .map_err(|_| PluginError::new("frame_io_error"))
}

/// Implement this trait in a Rust plugin crate and call [`serve`] from `main`.
///
/// The same process instance handles every request in a session, so fields on
/// `self` can hold pooled connections, prepared statements and buffers.
pub trait NativePlugin: Sized + Send + 'static {
    fn create() -> Result<Self, PluginError>;
    fn handle(&mut self, request: NativeRequest) -> Result<Value, PluginError>;
}

fn encode_response(response: &NativeResponse) -> Result<Vec<u8>, PluginError> {
    let bytes = serde_json::to_vec(response).map_err(|_| PluginError::new("invalid_response"))?;
    if bytes.len() > MAX_FRAME_BYTES {
        return Err(PluginError::new("response_too_large"));
    }
    Ok(bytes)
}

fn write_response<W: Write>(
    writer: &mut W,
    id: u64,
    outcome: Result<Value, PluginError>,
) -> Result<(), PluginError> {
    let response = match outcome {
        Ok(result) => NativeResponse::success(id, result),
        Err(error) => NativeResponse::failure(id, error),
    };
    let bytes = match encode_response(&response) {
        Ok(bytes) => bytes,
        Err(_) => serde_json::to_vec(&NativeResponse::failure(
            id,
            PluginError::new("response_too_large"),
        ))
        .map_err(|_| PluginError::new("invalid_response"))?,
    };
    write_frame(writer, &bytes)
}

/// Serve requests from `reader` to `writer` until EOF, a frame error, or a
/// panic in plugin code. Returns the process exit code.
pub fn serve_with<P: NativePlugin, R: Read, W: Write>(reader: &mut R, writer: &mut W) -> i32 {
    let mut plugin: Option<P> = None;
    loop {
        let payload = match read_frame(reader) {
            Ok(Some(payload)) => payload,
            Ok(None) => return 0,
            Err(_) => return 1,
        };
        let request: NativeRequest = match serde_json::from_slice(&payload) {
            Ok(request) => request,
            Err(_) => return 1,
        };
        if request.api_version != API_VERSION || request.id == 0 {
            return 1;
        }
        let id = request.id;
        if plugin.is_none() {
            match P::create() {
                Ok(instance) => plugin = Some(instance),
                Err(error) => {
                    let _ = write_response(writer, id, Err(error));
                    return 1;
                }
            }
        }
        let Some(instance) = plugin.as_mut() else {
            return 1;
        };
        let outcome = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            instance.handle(request)
        })) {
            Ok(result) => result,
            Err(_) => {
                let _ = write_response(writer, id, Err(PluginError::new("plugin_panic")));
                return 2;
            }
        };
        if write_response(writer, id, outcome).is_err() {
            return 1;
        }
    }
}

/// Run a native plugin process on stdin/stdout until the host closes stdin.
pub fn serve<P: NativePlugin>() -> ! {
    let stdin = std::io::stdin();
    let stdout = std::io::stdout();
    let mut reader = stdin.lock();
    let mut writer = stdout.lock();
    let code = serve_with::<P, _, _>(&mut reader, &mut writer);
    std::process::exit(code);
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    struct Echo {
        calls: u64,
    }

    impl NativePlugin for Echo {
        fn create() -> Result<Self, PluginError> {
            Ok(Self { calls: 0 })
        }

        fn handle(&mut self, request: NativeRequest) -> Result<Value, PluginError> {
            self.calls += 1;
            Ok(json!({"operation": request.operation, "calls": self.calls, "input": request.input}))
        }
    }

    #[test]
    fn frame_rejects_empty_oversized_and_partial_payloads() {
        let mut empty = &b"\0\0\0\0"[..];
        assert_eq!(read_frame(&mut empty).unwrap_err().code, "empty_frame");
        let mut huge = &b"\xff\xff\xff\xff"[..];
        assert_eq!(read_frame(&mut huge).unwrap_err().code, "frame_too_large");
        let mut partial = &b"\0\0\0\x04ab"[..];
        assert_eq!(
            read_frame(&mut partial).unwrap_err().code,
            "incomplete_frame"
        );
        let mut reader = &b""[..];
        assert!(read_frame(&mut reader).unwrap().is_none());
        let mut output = Vec::new();
        assert_eq!(
            write_frame(&mut output, &[]).unwrap_err().code,
            "empty_frame"
        );
    }

    #[test]
    fn incompatible_requests_fail_before_dispatch() {
        for (version, id) in [("native-v2", 1), (API_VERSION, 0)] {
            let mut buf = Vec::new();
            write_frame(
                &mut buf,
                &serde_json::to_vec(&NativeRequest {
                    api_version: version.into(),
                    id,
                    operation: "read".into(),
                    config: json!({}),
                    input: json!({}),
                })
                .unwrap(),
            )
            .unwrap();
            let mut out = Vec::new();
            assert_eq!(serve_with::<Echo, _, _>(&mut &buf[..], &mut out), 1);
            assert!(out.is_empty());
        }
    }

    #[test]
    fn serve_with_reuses_one_plugin_instance_across_frames() {
        let requests = [
            NativeRequest {
                api_version: API_VERSION.into(),
                id: 1,
                operation: "read".into(),
                config: json!({}),
                input: json!({"offset": 0}),
            },
            NativeRequest {
                api_version: API_VERSION.into(),
                id: 2,
                operation: "read".into(),
                config: json!({}),
                input: json!({"offset": 1}),
            },
        ];
        let mut input = Vec::new();
        for request in &requests {
            let bytes = serde_json::to_vec(request).unwrap();
            write_frame(&mut input, &bytes).unwrap();
        }
        let mut reader = &input[..];
        let mut output = Vec::new();
        assert_eq!(serve_with::<Echo, _, _>(&mut reader, &mut output), 0);
        let mut cursor = &output[..];
        let first: NativeResponse =
            serde_json::from_slice(&read_frame(&mut cursor).unwrap().unwrap()).unwrap();
        let second: NativeResponse =
            serde_json::from_slice(&read_frame(&mut cursor).unwrap().unwrap()).unwrap();
        assert_eq!(first.id, 1);
        assert_eq!(second.id, 2);
        assert_eq!(first.result.unwrap()["calls"], 1);
        assert_eq!(second.result.unwrap()["calls"], 2);
        assert!(read_frame(&mut cursor).unwrap().is_none());
    }
}
