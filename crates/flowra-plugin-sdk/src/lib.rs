//! Flowra plugin SDK v1.
//!
//! The host calls one exported WebAssembly function, `flowra_entry`, with a
//! JSON request placed in linear memory by the host. The guest returns a
//! packed `(pointer << 32) | length` pointing at a JSON response. All data
//! crosses the boundary as UTF-8 JSON through the two bounded host/guest
//! buffers; Rust memory layouts are never shared.
//!
//! Pure compute plugins must not import host capabilities. The only optional
//! import in SDK v1 is `flowra_host.clock_ms`, gated by the `clock` permission
//! in `plugin.toml`.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Version of the wire envelope exchanged with the host.
pub const API_VERSION: &str = "v1";
/// Version of the guest export ABI.
pub const SDK_VERSION: u32 = 1;

pub const EXPORT_MEMORY: &str = "memory";
pub const EXPORT_ALLOC: &str = "flowra_alloc";
pub const EXPORT_ENTRY: &str = "flowra_entry";

pub const HOST_MODULE: &str = "flowra_host";
pub const HOST_CLOCK_MS: &str = "clock_ms";
pub const HOST_FUNCTIONS: &[(&str, &str)] = &[(HOST_MODULE, HOST_CLOCK_MS)];

/// Permission name needed for importing [`HOST_CLOCK_MS`].
pub const PERMISSION_CLOCK: &str = "clock";
/// Trusted, explicitly allowlisted source in a separate Python process.
/// Uses the same JSON envelopes, never grants a WASM import.
pub const PROCESS_SOURCE: &str = "python-source-v1";
/// Trusted, explicitly allowlisted sink in a separate Python process. It may
/// write to a preconfigured target; sources use this permission never.
pub const PROCESS_SINK: &str = "python-sink-v1";
/// Trusted MySQL/source-style connector delivered as a resident Rust native
/// process. The executable is pinned by digest like every other plugin.
pub const NATIVE_SOURCE: &str = "rust-source-v1";
/// Trusted target connector delivered as a resident Rust native process.
pub const NATIVE_SINK: &str = "rust-sink-v1";

/// Largest request the host writes into guest memory.
pub const MAX_REQUEST_BYTES: usize = 32 * 1024;
/// Largest response the host accepts from guest memory.
pub const MAX_RESPONSE_BYTES: usize = 32 * 1024;

/// A request envelope written by the host.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Request {
    pub api_version: String,
    pub operation: String,
    #[serde(default)]
    pub config: Value,
    #[serde(default)]
    pub input: Value,
}

/// A machine-readable error from the host or a plugin.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PluginError {
    pub code: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

impl PluginError {
    pub fn new(code: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            path: None,
            message: None,
        }
    }

    pub fn at(code: impl Into<String>, path: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            path: Some(path.into()),
            message: None,
        }
    }

    pub fn detail(
        code: impl Into<String>,
        path: Option<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            code: code.into(),
            path,
            message: Some(message.into()),
        }
    }
}

/// Response envelope produced by the guest. `ok` must agree with the
/// presence of `result` or `error`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Response {
    pub api_version: String,
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<PluginError>,
}

impl Response {
    pub fn success(result: Value) -> Self {
        Self {
            api_version: API_VERSION.to_owned(),
            ok: true,
            result: Some(result),
            error: None,
        }
    }

    pub fn failure(error: PluginError) -> Self {
        Self {
            api_version: API_VERSION.to_owned(),
            ok: false,
            result: None,
            error: Some(error),
        }
    }
}

/// Implemented by each plugin crate. The host only ever sees the JSON
/// request and response.
pub type Handler = fn(Request) -> Result<Value, PluginError>;

/// Allocate a guest buffer for the host. Returns 0 on an oversized request.
#[doc(hidden)]
pub fn __alloc(len: u32) -> u32 {
    if len == 0 || len as usize > MAX_REQUEST_BYTES {
        return 0;
    }
    // `Vec::with_capacity` may allocate more, but the host never writes more
    // than `len` bytes. The allocation belongs to the guest for this call and
    // is released when the store is dropped after one invocation.
    let mut buffer = Vec::<u8>::with_capacity(len as usize);
    let pointer = buffer.as_mut_ptr();
    std::mem::forget(buffer);
    pointer as usize as u32
}

/// Decode a request, run the plugin handler and return a packed response.
/// The returned pointer is valid until the host drops the guest store.
#[doc(hidden)]
pub fn __entry(handler: Handler, pointer: u32, len: u32) -> u64 {
    let result = if pointer == 0 || len as usize > MAX_REQUEST_BYTES {
        Err(PluginError::new("invalid_request"))
    } else {
        // The host wrote exactly `len` bytes at `pointer` before calling us.
        // `pointer` and `len` come from checked linear-memory bounds in the
        // host; this is the only unsafe operation in the SDK.
        let bytes =
            unsafe { std::slice::from_raw_parts(pointer as usize as *const u8, len as usize) };
        match serde_json::from_slice::<Request>(bytes) {
            Ok(request) if request.api_version == API_VERSION => {
                std::panic::catch_unwind(|| handler(request))
                    .unwrap_or_else(|_| Err(PluginError::new("plugin_panic")))
            }
            Ok(_) => Err(PluginError::new("invalid_api_version")),
            Err(_) => Err(PluginError::new("invalid_request")),
        }
    };
    let response = match result {
        Ok(value) => Response::success(value),
        Err(error) => Response::failure(error),
    };
    let bytes = match serde_json::to_vec(&response) {
        Ok(bytes) if bytes.len() <= MAX_RESPONSE_BYTES => bytes,
        _ => serde_json::to_vec(&Response::failure(PluginError::new("response_too_large")))
            .unwrap_or_default(),
    };
    let mut buffer = bytes.into_boxed_slice();
    let pointer = buffer.as_mut_ptr() as usize as u32;
    let len = buffer.len() as u64;
    std::mem::forget(buffer);
    (u64::from(pointer) << 32) | len
}

/// Export the two ABI functions for a plugin handler.
///
/// ```ignore
/// fn handle(request: flowra_plugin_sdk::Request) -> Result<serde_json::Value, flowra_plugin_sdk::PluginError> {
///     // ...
/// }
/// flowra_plugin_sdk::export_plugin!(handle);
/// ```
#[macro_export]
macro_rules! export_plugin {
    ($handler:path) => {
        #[unsafe(no_mangle)]
        pub extern "C" fn flowra_alloc(len: u32) -> u32 {
            $crate::__alloc(len)
        }

        #[unsafe(no_mangle)]
        pub extern "C" fn flowra_entry(pointer: u32, len: u32) -> u64 {
            $crate::__entry($handler, pointer, len)
        }
    };
}

#[cfg(target_arch = "wasm32")]
mod host {
    #[link(wasm_import_module = "flowra_host")]
    unsafe extern "C" {
        fn clock_ms() -> i64;
    }

    /// Current wall-clock time in milliseconds. Importing this function
    /// requires the `clock` permission in `plugin.toml`.
    pub fn now_ms() -> i64 {
        // The host provides this import only after checking the manifest.
        unsafe { clock_ms() }
    }
}

#[cfg(target_arch = "wasm32")]
pub use host::now_ms;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn response_round_trips_without_unknown_fields() {
        let response = Response::success(serde_json::json!({"records": []}));
        let encoded = serde_json::to_vec(&response).unwrap();
        let decoded: Response = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(decoded, response);
        let mut value = serde_json::to_value(&response).unwrap();
        value["extra"] = serde_json::json!(true);
        assert!(serde_json::from_value::<Response>(value).is_err());
    }

    #[test]
    fn guest_errors_are_machine_readable() {
        let error = PluginError::at("bad_value", "/config/count");
        let value = serde_json::to_value(&error).unwrap();
        assert_eq!(value["code"], "bad_value");
        assert_eq!(value["path"], "/config/count");
        assert!(value.get("message").is_none());
    }
}
