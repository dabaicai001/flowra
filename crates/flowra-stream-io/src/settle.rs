//! Maintenance-plane settlement for stream output batches.
//!
//! This is a separate program from both the source Worker and the Doris sink.
//! It holds only the staging grants needed to read `stream_outputs`/`batches`
//! and execute `flowra_io.confirm_output`; it never reads source or Doris
//! credentials. Delivery is delegated to a resident `flowra-doris-sink` child
//! process (`rust-sink-v1`) whose environment contains only its own profile and
//! vault paths. A head-of-line output is confirmed only after the sink reports
//! a verified Stream Load success (`applied=true`, `alreadyApplied=false`,
//! matching handle and row count). Any other result stops settlement and
//! leaves the outstanding row untouched for an operator.
use super::*;
use flowra_security::vault::{SecretVault, load_key_file};
use serde::Deserialize;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread;
use std::time::{Duration, Instant};

const DEFAULT_POLL_MS: u64 = 500;
const DEFAULT_SINK_TIMEOUT_MS: u64 = 45_000;
const HEAD_QUERY: &str = "SELECT s.first_seq, s.next_seq, s.handle, b.digest, b.staging_id, b.body \
     FROM flowra_io.stream_outputs s \
     JOIN flowra_io.batches b ON b.stream = s.stream AND b.handle = s.handle \
     WHERE s.stream = $1 \
       AND s.first_seq = (SELECT min(x.first_seq) FROM flowra_io.stream_outputs x WHERE x.stream = $1) \
     ORDER BY s.first_seq LIMIT 1";

#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct SettleProfile {
    stream: String,
    batches: profile::Database,
    sink: SinkTarget,
    #[serde(default = "default_poll_ms")]
    poll_ms: u64,
    #[serde(default = "default_sink_timeout_ms")]
    sink_timeout_ms: u64,
}

#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct SinkTarget {
    binary: PathBuf,
    profile: String,
    schema_policy: String,
    env: SinkEnv,
}

/// The sink child is started with an empty environment plus exactly these
/// paths. It never inherits the settler's own profile or vault variables.
#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct SinkEnv {
    #[serde(rename = "FLOWRA_NATIVE_PROFILES")]
    profiles: PathBuf,
    #[serde(rename = "FLOWRA_VAULT")]
    vault: PathBuf,
    #[serde(rename = "FLOWRA_VAULT_KEY_FILE")]
    vault_key: PathBuf,
}

fn default_poll_ms() -> u64 {
    DEFAULT_POLL_MS
}

fn default_sink_timeout_ms() -> u64 {
    DEFAULT_SINK_TIMEOUT_MS
}

impl SettleProfile {
    fn validate(&self) -> Result<()> {
        if !profile::identifier(&self.stream)
            || !(50..=60_000).contains(&self.poll_ms)
            || !(1_000..=120_000).contains(&self.sink_timeout_ms)
            || !profile::identifier(&self.sink.profile)
            || self.sink.schema_policy != "block"
            || !self.sink.binary.is_absolute()
            || !self.sink.env.profiles.is_absolute()
            || !self.sink.env.vault.is_absolute()
            || !self.sink.env.vault_key.is_absolute()
        {
            return Err("invalid_settle_config");
        }
        Ok(())
    }
}

#[derive(Debug, PartialEq)]
struct Head {
    first_seq: i64,
    next_seq: i64,
    handle: String,
    digest: String,
    staging_id: i64,
    rows: Vec<Value>,
}

/// Bind the head row to its immutable content before any external effect.
/// `first_seq`/`next_seq` come from the outbox, the body and digest from the
/// shared batch; every piece must agree with the stream and with each other.
fn validate_head(
    stream: &str,
    first_seq: i64,
    next_seq: i64,
    handle: &str,
    digest: &str,
    staging_id: i64,
    body: &str,
) -> Result<Head> {
    let lower_hex = |value: &str, length: usize| {
        value.len() == length
            && value
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    };
    if first_seq < 0 || staging_id < 1 {
        return Err("invalid_output");
    }
    if !lower_hex(handle, 32) || !lower_hex(digest, 64) || &digest[..32] != handle {
        return Err("invalid_output");
    }
    if batch_digest(stream, body) != digest {
        return Err("corrupt_output");
    }
    let rows: Vec<Value> = serde_json::from_str(body).map_err(|_| "corrupt_output")?;
    if rows.is_empty() || rows.len() > 500 {
        return Err("corrupt_output");
    }
    let expected_next = first_seq
        .checked_add(rows.len() as i64)
        .ok_or("invalid_output")?;
    if next_seq != expected_next {
        return Err("invalid_output");
    }
    for (index, row) in rows.iter().enumerate() {
        if row["seq"].as_i64() != Some(first_seq + index as i64) || !row["event"].is_object() {
            return Err("corrupt_output");
        }
    }
    Ok(Head {
        first_seq,
        next_seq,
        handle: handle.to_owned(),
        digest: digest.to_owned(),
        staging_id,
        rows,
    })
}

async fn load_head(db: &Client, stream: &str) -> Result<Option<Head>> {
    let row = db
        .query_opt(HEAD_QUERY, &[&stream])
        .await
        .map_err(|_| "settlement_store_unavailable")?
        .map(|row| {
            Ok::<_, &'static str>((
                row.try_get::<_, i64>(0).map_err(|_| "invalid_output")?,
                row.try_get::<_, i64>(1).map_err(|_| "invalid_output")?,
                row.try_get::<_, String>(2).map_err(|_| "invalid_output")?,
                row.try_get::<_, String>(3).map_err(|_| "invalid_output")?,
                row.try_get::<_, i64>(4).map_err(|_| "invalid_output")?,
                row.try_get::<_, String>(5).map_err(|_| "invalid_output")?,
            ))
        });
    let Some((first_seq, next_seq, handle, digest, staging_id, body)) = row.transpose()? else {
        return Ok(None);
    };
    validate_head(
        stream, first_seq, next_seq, &handle, &digest, staging_id, &body,
    )
    .map(Some)
}

/// The sink's read-only `inspect` result must still describe exactly the batch
/// the settler validated, with the expected at-least-once contract.
fn check_inspect(result: &Value, handle: &str, rows: usize) -> Result<()> {
    let sink = &result["sink"];
    if sink["handle"].as_str() != Some(handle)
        || sink["rows"].as_u64() != Some(rows as u64)
        || sink["output"]["level"] != "at_least_once"
    {
        return Err("unverified_inspect");
    }
    Ok(())
}

/// Only a fresh, verified Stream Load may be confirmed. `Label Already Exists`
/// is never returned as a successful apply by the sink, and even a successful
/// envelope is rejected unless `applied=true`, `alreadyApplied=false` and the
/// handle/row count match the locally validated head.
fn check_applied(result: &Value, handle: &str, rows: usize) -> Result<()> {
    let sink = &result["sink"];
    if sink["handle"].as_str() != Some(handle)
        || sink["rows"].as_u64() != Some(rows as u64)
        || sink["applied"] != true
        || sink["alreadyApplied"] != false
        || sink["output"]["level"] != "at_least_once"
    {
        return Err("unverified_apply");
    }
    Ok(())
}

async fn confirm(db: &Client, stream: &str, head: &Head) -> Result<bool> {
    // confirm_output itself re-checks that first_seq is the stream's minimum
    // and that release_batch matches the digest and staging_id in one statement.
    db.query_one(
        "SELECT flowra_io.confirm_output($1,$2,$3,$4,$5)",
        &[
            &stream,
            &head.first_seq,
            &head.handle,
            &head.digest,
            &head.staging_id,
        ],
    )
    .await
    .map_err(|_| "confirm_failed")?
    .try_get::<_, bool>(0)
    .map_err(|_| "confirm_failed")
}

struct Sink {
    child: Child,
    stdin: Option<ChildStdin>,
    responses: Receiver<std::result::Result<Vec<u8>, String>>,
    next_id: u64,
    profile: String,
    schema_policy: String,
    timeout: Duration,
}

impl Sink {
    fn spawn(target: &SinkTarget, timeout: Duration) -> std::result::Result<Self, String> {
        let mut child = Command::new(&target.binary)
            .env_clear()
            .env("FLOWRA_NATIVE_PROFILES", &target.env.profiles)
            .env("FLOWRA_VAULT", &target.env.vault)
            .env("FLOWRA_VAULT_KEY_FILE", &target.env.vault_key)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .map_err(|_| "sink_spawn_failed".to_owned())?;
        let stdin = child.stdin.take().ok_or("sink_spawn_failed")?;
        let stdout = child.stdout.take().ok_or("sink_spawn_failed")?;
        let (sender, responses) = mpsc::channel();
        thread::spawn(move || read_responses(stdout, sender));
        Ok(Self {
            child,
            stdin: Some(stdin),
            responses,
            next_id: 0,
            profile: target.profile.clone(),
            schema_policy: target.schema_policy.clone(),
            timeout,
        })
    }

    fn call(&mut self, operation: &str, handle: &str) -> std::result::Result<Value, String> {
        self.next_id = self
            .next_id
            .checked_add(1)
            .ok_or_else(|| "sink_protocol".to_owned())?;
        let id = self.next_id;
        let request = json!({
            "apiVersion": "native-v1",
            "id": id,
            "operation": operation,
            "config": {"profile": self.profile, "schema_policy": self.schema_policy},
            "input": {"batch": handle},
        });
        let payload = serde_json::to_vec(&request).map_err(|_| "sink_protocol".to_owned())?;
        let stdin = self
            .stdin
            .as_mut()
            .ok_or_else(|| "sink_closed".to_owned())?;
        flowra_native_sdk::write_frame(stdin, &payload).map_err(|_| "sink_closed".to_owned())?;
        let deadline = Instant::now() + self.timeout;
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err("sink_timeout".to_owned());
        }
        match self.responses.recv_timeout(left) {
            Ok(Ok(payload)) => {
                let response: Value =
                    serde_json::from_slice(&payload).map_err(|_| "sink_protocol".to_owned())?;
                if response["apiVersion"] != "native-v1" || response["id"] != id {
                    return Err("sink_protocol".to_owned());
                }
                if response["ok"] == true {
                    return Ok(response["result"].clone());
                }
                Err(error_code(&response["error"]["code"]))
            }
            Ok(Err(code)) => Err(code),
            Err(mpsc::RecvTimeoutError::Timeout) => Err("sink_timeout".to_owned()),
            Err(mpsc::RecvTimeoutError::Disconnected) => Err("sink_closed".to_owned()),
        }
    }

    fn close(mut self) {
        drop(self.stdin.take());
        let end = Instant::now() + Duration::from_secs(3);
        while Instant::now() < end {
            if matches!(self.child.try_wait(), Ok(Some(_))) {
                return;
            }
            thread::sleep(Duration::from_millis(25));
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for Sink {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn read_responses(
    mut stdout: std::process::ChildStdout,
    sender: Sender<std::result::Result<Vec<u8>, String>>,
) {
    loop {
        match flowra_native_sdk::read_frame(&mut stdout) {
            Ok(Some(payload)) => {
                if sender.send(Ok(payload)).is_err() {
                    return;
                }
            }
            Ok(None) => {
                let _ = sender.send(Err("sink_closed".to_owned()));
                return;
            }
            Err(_) => {
                let _ = sender.send(Err("sink_frame_invalid".to_owned()));
                return;
            }
        }
    }
}

fn error_code(value: &Value) -> String {
    value
        .as_str()
        .filter(|code| {
            !code.is_empty()
                && code.len() <= 64
                && code.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        })
        .unwrap_or("sink_error")
        .to_owned()
}

fn open_vault() -> Result<SecretVault> {
    let path = |var: &str| {
        std::env::var_os(var)
            .map(PathBuf::from)
            .filter(|p| p.is_absolute())
            .ok_or("path_missing")
    };
    let key = load_key_file(&path("FLOWRA_VAULT_KEY_FILE")?).map_err(|_| "vault_unavailable")?;
    SecretVault::open(&path("FLOWRA_VAULT")?, &key).map_err(|_| "vault_unavailable")
}

fn emit(event: &Value) {
    println!("{event}");
    let _ = std::io::stdout().flush();
}

fn blocked(stream: &str, head: Option<&Head>, code: &str, confirmed: u64) -> i32 {
    let mut event = json!({
        "event": "blocked",
        "stream": stream,
        "code": code,
        "confirmed": confirmed,
    });
    if let Some(head) = head {
        event["first_seq"] = json!(head.first_seq);
        event["next_seq"] = json!(head.next_seq);
        event["handle"] = json!(head.handle);
    }
    emit(&event);
    2
}

/// Run settlement until blocked (`2`), until `max_batches` confirmations were
/// made, or until the outbox is empty in `--once` mode (`0`). An explicit
/// `max_batches` bounds one operator invocation. Configuration, vault or
/// connection failures return `1`.
pub fn run(config_path: &Path, once: bool, max_batches: u64) -> i32 {
    match execute(config_path, once, max_batches) {
        Ok(code) => code,
        Err(code) => {
            eprintln!("{}", json!({"event": "error", "code": code, "ok": false}));
            1
        }
    }
}

fn execute(config_path: &Path, once: bool, max_batches: u64) -> std::result::Result<i32, String> {
    let raw = profile::read(config_path).map_err(str::to_owned)?;
    let config: SettleProfile =
        serde_json::from_slice(&raw).map_err(|_| "invalid_settle_config".to_owned())?;
    config.validate().map_err(str::to_owned)?;
    let vault = open_vault().map_err(str::to_owned)?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|_| "runtime_unavailable".to_owned())?;
    let db = runtime
        .block_on(config.batches.connect(&vault))
        .map_err(str::to_owned)?;
    let mut sink = Sink::spawn(&config.sink, Duration::from_millis(config.sink_timeout_ms))?;
    let mut confirmed = 0u64;
    loop {
        let head = match runtime.block_on(load_head(&db, &config.stream)) {
            Ok(head) => head,
            Err(code) => {
                sink.close();
                return Ok(blocked(&config.stream, None, code, confirmed));
            }
        };
        let Some(head) = head else {
            if once {
                emit(&json!({
                    "event": "idle",
                    "stream": config.stream,
                    "confirmed": confirmed,
                }));
                sink.close();
                return Ok(0);
            }
            thread::sleep(Duration::from_millis(config.poll_ms));
            continue;
        };
        let outcome = sink
            .call("inspect", &head.handle)
            .and_then(
                |result| match check_inspect(&result, &head.handle, head.rows.len()) {
                    Ok(()) => sink.call("apply", &head.handle),
                    Err(code) => Err(code.to_owned()),
                },
            )
            .and_then(
                |result| match check_applied(&result, &head.handle, head.rows.len()) {
                    Ok(()) => Ok(result),
                    Err(code) => Err(code.to_owned()),
                },
            );
        if let Err(code) = outcome {
            sink.close();
            return Ok(blocked(&config.stream, Some(&head), &code, confirmed));
        }
        match runtime.block_on(confirm(&db, &config.stream, &head)) {
            Ok(true) => {
                confirmed += 1;
                emit(&json!({
                    "event": "confirmed",
                    "stream": config.stream,
                    "first_seq": head.first_seq,
                    "next_seq": head.next_seq,
                    "handle": head.handle,
                    "rows": head.rows.len(),
                    "staging_id": head.staging_id,
                }));
                if max_batches > 0 && confirmed >= max_batches {
                    emit(&json!({
                        "event": "stopped",
                        "reason": "max_batches",
                        "stream": config.stream,
                        "confirmed": confirmed,
                    }));
                    sink.close();
                    return Ok(0);
                }
            }
            Ok(false) => {
                sink.close();
                return Ok(blocked(
                    &config.stream,
                    Some(&head),
                    "confirm_rejected",
                    confirmed,
                ));
            }
            Err(code) => {
                sink.close();
                return Ok(blocked(&config.stream, Some(&head), code, confirmed));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn batch(stream: &str, rows: &[(i64, &str)]) -> (String, String, String) {
        let body = Value::Array(
            rows.iter()
                .map(|(seq, region)| json!({"seq": seq, "event": {"record": {"region": region}}}))
                .collect(),
        )
        .to_string();
        let digest = batch_digest(stream, &body);
        let handle = digest[..32].to_owned();
        (handle, digest, body)
    }

    fn config() -> Value {
        // Platform-native absolute paths: "/etc/..." is not absolute on Windows.
        let root = std::env::temp_dir().join("flowra-settle-test");
        let path = |name: &str| root.join(name).to_string_lossy().into_owned();
        json!({
            "stream": "orders_stream",
            "batches": {"host": "stage.internal", "port": 5432, "database": "stage",
                "ca": path("ca.pem"), "user_secret": "settler", "password_secret": "settler-pass"},
            "sink": {"binary": path("flowra-doris-sink"), "profile": "doris_sink",
                "schema_policy": "block",
                "env": {"FLOWRA_NATIVE_PROFILES": path("sink.json"),
                    "FLOWRA_VAULT": path("sink.vault"),
                    "FLOWRA_VAULT_KEY_FILE": path("sink.key")}},
            "poll_ms": 100,
        })
    }

    fn profile() -> SettleProfile {
        serde_json::from_value(config()).unwrap()
    }

    #[test]
    fn config_binds_only_absolute_paths_and_blocking_policy() {
        let valid = profile();
        assert!(valid.validate().is_ok());
        let mut wrong = config();
        for (path, value) in [
            ("/stream", json!("bad-name")),
            ("/poll_ms", json!(0)),
            ("/sink/profile", json!("bad name")),
            ("/sink/schema_policy", json!("allow")),
            ("/sink/binary", json!("relative/sink")),
            ("/sink/env/FLOWRA_VAULT", json!("relative.vault")),
        ] {
            let mut broken = wrong.clone();
            *broken.pointer_mut(path).unwrap() = value;
            let parsed: SettleProfile = serde_json::from_value(broken).unwrap();
            assert_eq!(parsed.validate(), Err("invalid_settle_config"), "{path}");
        }
        wrong["sink"]["surprise"] = json!(true);
        assert!(serde_json::from_value::<SettleProfile>(wrong).is_err());
    }

    #[test]
    fn head_validation_binds_stream_content_positions_and_staging_identity() {
        let (handle, digest, body) = batch("orders_stream", &[(0, "east"), (1, "west")]);
        let head = validate_head("orders_stream", 0, 2, &handle, &digest, 7, &body).unwrap();
        assert_eq!(head.rows.len(), 2);
        assert_eq!(head.next_seq, 2);
        // The same batch cannot be attributed to another stream.
        assert_eq!(
            validate_head("other_stream", 0, 2, &handle, &digest, 7, &body),
            Err("corrupt_output")
        );
        // Handle, digest and staging identity must be present and agree.
        assert_eq!(
            validate_head("orders_stream", 0, 2, &handle, &digest, 0, &body),
            Err("invalid_output")
        );
        assert_eq!(
            validate_head(
                "orders_stream",
                0,
                2,
                &handle.to_uppercase(),
                &digest,
                7,
                &body
            ),
            Err("invalid_output")
        );
        assert_eq!(
            validate_head("orders_stream", 0, 2, &handle, &"0".repeat(64), 7, &body),
            Err("invalid_output")
        );
        // Sequence numbers must be contiguous from first_seq and next_seq exact.
        assert_eq!(
            validate_head("orders_stream", 1, 3, &handle, &digest, 7, &body),
            Err("corrupt_output")
        );
        assert_eq!(
            validate_head("orders_stream", 0, 3, &handle, &digest, 7, &body),
            Err("invalid_output")
        );
        assert_eq!(
            validate_head("orders_stream", 0, 2, &handle, &digest, 7, "[]"),
            Err("corrupt_output")
        );
        let gap = r#"[{"seq":0,"event":{}},{"seq":2,"event":{}}]"#;
        let digest = batch_digest("orders_stream", gap);
        assert_eq!(
            validate_head("orders_stream", 0, 2, &digest[..32], &digest, 7, gap),
            Err("corrupt_output")
        );
        // A body whose digest matches but lacks an object event is corrupt too.
        let bad_event = r#"[{"seq":0,"event":1}]"#;
        let digest = batch_digest("orders_stream", bad_event);
        assert_eq!(
            validate_head("orders_stream", 0, 1, &digest[..32], &digest, 7, bad_event),
            Err("corrupt_output")
        );
    }

    #[test]
    fn confirmation_requires_fresh_verified_apply_with_matching_batch() {
        let good = json!({"sink": {"handle": "a".repeat(32), "rows": 2,
            "output": {"level": "at_least_once"}, "schemaStatus": "unverified",
            "applied": true, "alreadyApplied": false}});
        let handle = "a".repeat(32);
        assert!(check_inspect(&good, &handle, 2).is_ok());
        assert!(check_applied(&good, &handle, 2).is_ok());
        for (path, value) in [
            ("/sink/applied", json!(false)),
            ("/sink/alreadyApplied", json!(true)),
            ("/sink/rows", json!(3)),
            ("/sink/handle", json!("b".repeat(32))),
            ("/sink/output/level", json!("exactly_once")),
        ] {
            let mut broken = good.clone();
            *broken.pointer_mut(path).unwrap() = value;
            assert_eq!(
                check_applied(&broken, &handle, 2),
                Err("unverified_apply"),
                "{path}"
            );
        }
        let mut inspect_only = good.clone();
        inspect_only["sink"]["applied"] = json!(false);
        assert!(check_inspect(&inspect_only, &handle, 2).is_ok());
        assert_eq!(
            check_applied(&inspect_only, &handle, 2),
            Err("unverified_apply")
        );
        assert_eq!(check_inspect(&good, &handle, 1), Err("unverified_inspect"));
        // Sink error codes are bounded identifiers; anything else is a generic error.
        assert_eq!(error_code(&json!("commit_unknown")), "commit_unknown");
        assert_eq!(error_code(&json!("line\nbreak")), "sink_error");
        assert_eq!(error_code(&json!(7)), "sink_error");
    }
}
