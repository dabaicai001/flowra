//! Resident Rust example source used to validate the P01 native runtime.
//!
//! Normal reads are deterministic. The additional `behavior` modes are
//! runtime acceptance injectors (crash, hang, memory pressure, CPU burn and
//! oversized frames); they are not production connector features.

use flowra_native_sdk::{NativePlugin, NativeRequest, PluginError, serve};
use serde_json::{Value, json};
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::io::Write;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

struct Source {
    calls: u64,
    snapshots: u64,
    children: Vec<Child>,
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
            // Fixed CPU work, independent of wall-clock throttling: the same
            // loop must take longer when the OS caps CPU share.
            let iterations = delay_ms.max(1).saturating_mul(100_000);
            let mut spin = 0_u64;
            for _ in 0..iterations {
                spin = spin.wrapping_add(1);
                std::hint::black_box(spin);
            }
        }
        "write" => {
            let path = text(config, "path", "");
            if path.is_empty() {
                return Err(PluginError::new("missing_test_path"));
            }
            let mut file = std::fs::OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(path)
                .map_err(|_| PluginError::new("disk_write_failed"))?;
            let data = vec![0x5a_u8; bytes];
            file.write_all(&data)
                .and_then(|_| file.sync_all())
                .map_err(|_| PluginError::new("disk_write_failed"))?;
        }
        "normal" | "" if delay_ms > 0 => std::thread::sleep(Duration::from_millis(delay_ms)),
        _ => {}
    }
    Ok(())
}

fn handle_digest(snapshot_id: &str, rows: u64) -> String {
    let mut first = DefaultHasher::new();
    snapshot_id.hash(&mut first);
    rows.hash(&mut first);
    let mut second = DefaultHasher::new();
    first.finish().hash(&mut second);
    format!("{:016x}{:016x}", first.finish(), second.finish())
}

impl NativePlugin for Source {
    fn create() -> Result<Self, PluginError> {
        Ok(Self {
            calls: 0,
            snapshots: 0,
            children: Vec::new(),
        })
    }

    fn handle(&mut self, request: NativeRequest) -> Result<Value, PluginError> {
        self.calls += 1;
        let config = &request.config;
        let rows = number(config, "rows");
        let prefix = text(config, "prefix", "row");
        if text(config, "behavior", "normal") == "huge" {
            let size = number(config, "bytes") as usize;
            return Ok(json!({
                "records": [],
                "next": null,
                "done": true,
                "padding": "x".repeat(size)
            }));
        }
        inject(config)?;
        if text(config, "behavior", "normal") == "tree" {
            let path = text(config, "pidPath", "");
            if path.is_empty() {
                return Err(PluginError::new("missing_test_path"));
            }
            let child = Command::new(
                std::env::current_exe().map_err(|_| PluginError::new("child_spawn_failed"))?,
            )
            .arg("--idle-child")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|_| PluginError::new("child_spawn_failed"))?;
            std::fs::write(path, format!("{}\n", child.id()))
                .map_err(|_| PluginError::new("child_spawn_failed"))?;
            self.children.push(child);
        }
        match request.operation.as_str() {
            "discover" => Ok(json!({
                "schema": [
                    {"name":"id","type":"integer","nullable":false},
                    {"name":"name","type":"string","nullable":false},
                    {"name":"pid","type":"integer","nullable":false},
                    {"name":"residentCalls","type":"integer","nullable":false}
                ]
            })),
            "read" => {
                let offset = request
                    .input
                    .get("offset")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                let limit = request
                    .input
                    .get("limit")
                    .and_then(Value::as_u64)
                    .unwrap_or(rows.saturating_sub(offset))
                    .min(1024);
                let available = rows.saturating_sub(offset);
                let count = available.min(limit);
                let mut records = Vec::with_capacity(count as usize);
                for index in 0..count {
                    let id = offset + index;
                    records.push(json!({
                        "id": id,
                        "name": format!("{prefix}-{id}"),
                        "pid":std::process::id(),
                        "residentCalls": self.calls
                    }));
                }
                let next = offset + count;
                let done = next >= rows;
                Ok(json!({
                    "records": records,
                    "next": if done { Value::Null } else { json!(next) },
                    "done": done
                }))
            }
            "snapshot" => {
                self.snapshots += 1;
                let snapshot_id = request
                    .input
                    .get("snapshotId")
                    .and_then(Value::as_str)
                    .unwrap_or("snapshot");
                let handle = handle_digest(&format!("{snapshot_id}:{}", self.snapshots), rows);
                Ok(json!({
                    "snapshot": {
                        "snapshotId": snapshot_id,
                        "handle": handle,
                        "parent": null,
                        "base": {"rowCount": rows, "shardCount": 1},
                        "position": {"file": "native-bin.000001", "offset": rows},
                        "transactions": 1,
                        "changes": rows,
                        "shards": 1,
                        "calls": self.calls
                    }
                }))
            }
            _ => Err(PluginError::new("unsupported_operation")),
        }
    }
}

fn main() {
    if std::env::args().nth(1).as_deref() == Some("--idle-child") {
        loop {
            std::thread::sleep(Duration::from_secs(60));
        }
    }
    serve::<Source>();
}
