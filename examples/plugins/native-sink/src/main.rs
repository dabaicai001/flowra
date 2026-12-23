//! Resident Rust example sink used to validate the P01 native runtime.
//!
//! It keeps resident call/sequence counters to prove process reuse and
//! returns the bounded sink result envelopes required by the Worker. It does
//! not write to an external database, so it only declares `at_least_once`.

use flowra_native_sdk::{NativePlugin, NativeRequest, PluginError, serve};
use serde_json::{Value, json};
use std::time::Duration;

struct Sink {
    calls: u64,
    applied: u64,
}

fn number(config: &Value, key: &str) -> u64 {
    config.get(key).and_then(Value::as_u64).unwrap_or(0)
}

fn text<'a>(config: &'a Value, key: &str, default: &'a str) -> &'a str {
    config.get(key).and_then(Value::as_str).unwrap_or(default)
}

fn inject(config: &Value) -> Result<(), PluginError> {
    let bytes = number(config, "bytes") as usize;
    let delay_ms = number(config, "delay_ms");
    match text(config, "behavior", "normal") {
        "crash" => std::process::abort(),
        "hang" => loop {
            std::thread::sleep(Duration::from_secs(60));
        },
        "oom" => {
            let mut memory = Vec::with_capacity(bytes);
            for index in 0..bytes {
                memory.push((index % 251) as u8);
            }
            std::hint::black_box(&memory);
        }
        "burn" => {
            let iterations = delay_ms.max(1).saturating_mul(100_000);
            let mut spin = 0_u64;
            for _ in 0..iterations {
                spin = spin.wrapping_add(1);
                std::hint::black_box(spin);
            }
        }
        "normal" | "" if delay_ms > 0 => std::thread::sleep(Duration::from_millis(delay_ms)),
        _ => {}
    }
    Ok(())
}

fn output() -> Value {
    json!({"level": "at_least_once"})
}

impl NativePlugin for Sink {
    fn create() -> Result<Self, PluginError> {
        Ok(Self {
            calls: 0,
            applied: 0,
        })
    }

    fn handle(&mut self, request: NativeRequest) -> Result<Value, PluginError> {
        self.calls += 1;
        let config = &request.config;
        if text(config, "behavior", "normal") == "huge" {
            let size = number(config, "bytes") as usize;
            return Ok(json!({
                "sink": {"connected": true, "tableExists": true, "output": output()},
                "padding": "x".repeat(size)
            }));
        }
        inject(config)?;
        match request.operation.as_str() {
            "test" => Ok(json!({
                "sink": {
                    "connected": true,
                    "tableExists": true,
                    "columns": [
                        {"name": "id", "type": "integer"},
                        {"name": "name", "type": "string"}
                    ],
                    "output": output()
                },
                "residentCalls": self.calls
            })),
            "inspect" => Ok(json!({
                "sink": {"schemaStatus": "match", "output": output()},
                "residentCalls": self.calls
            })),
            "apply" | "rebase" => {
                self.applied += 1;
                let handle = request
                    .input
                    .get("batch")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                Ok(json!({
                    "sink": {
                        "handle": handle,
                        "applied": true,
                        "alreadyApplied": false,
                        "seq": self.applied,
                        "rows": 1,
                        "rowsAffected": 1,
                        "written": 1,
                        "deleted": 0,
                        "transactions": 1,
                        "schemaVersion": 1,
                        "output": output()
                    },
                    "residentCalls": self.calls
                }))
            }
            _ => Err(PluginError::new("unsupported_operation")),
        }
    }
}

fn main() {
    serve::<Sink>();
}
