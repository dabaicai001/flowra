use serde_json::Value;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::thread;
use std::time::{Duration, Instant};

#[path = "control/mod.rs"]
mod control;
#[path = "../examples/support/mod.rs"]
mod support;

const COORDINATOR: &str = env!("CARGO_BIN_EXE_flowra-coordinator");
const WORKER: &str = env!("CARGO_BIN_EXE_flowra-worker");
const TIMEOUT: Duration = Duration::from_secs(10);

struct TestConfig(PathBuf);

impl TestConfig {
    fn new(case: &str, body: &str) -> Self {
        let name = format!("flowra-{}-{case}.json", std::process::id());
        let path = std::env::temp_dir().join(name);
        let mut file = File::create_new(&path).unwrap();
        let config = Self(path);
        file.write_all(body.as_bytes()).unwrap();
        config
    }
}

impl Drop for TestConfig {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

struct Process {
    child: Child,
    events: Receiver<String>,
    address: Option<String>,
}

impl Process {
    fn start(bin: &str, config: &Path, console: bool) -> Self {
        let mut command = Command::new(bin);
        command.arg("--config").arg(config);
        if console {
            command.arg("--console");
        }
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let stdout = child.stdout.take().unwrap();
        let (tx, events) = mpsc::sync_channel(8);
        thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                if tx.send(line.unwrap()).is_err() {
                    break;
                }
            }
        });
        let mut process = Self {
            child,
            events,
            address: None,
        };
        let started = process.event();
        process.address = started["control_address"].as_str().map(str::to_owned);
        let expected: Value = serde_json::from_slice(&fs::read(config).unwrap()).unwrap();
        assert_eq!(started["event"], "started");
        assert_eq!(started["node_id"], expected["node_id"]);
        assert_eq!(started["role"], expected["role"]);
        assert_eq!(started["console"], console);
        process
    }

    fn event(&self) -> Value {
        let line = self
            .events
            .recv_timeout(TIMEOUT)
            .expect("missing process event");
        let event: Value = serde_json::from_str(&line).unwrap();
        assert!(event["timestamp_ms"].is_u64());
        event
    }

    fn send(&mut self, command: &str) -> Value {
        writeln!(self.child.stdin.as_mut().unwrap(), "{command}").unwrap();
        self.event()
    }

    fn stop(mut self, reason: &str) {
        match reason {
            "shutdown" => writeln!(self.child.stdin.as_mut().unwrap(), "shutdown").unwrap(),
            "eof" => drop(self.child.stdin.take()),
            #[cfg(unix)]
            "signal" => {
                assert!(
                    Command::new("kill")
                        .arg("-TERM")
                        .arg(self.child.id().to_string())
                        .status()
                        .unwrap()
                        .success()
                );
            }
            _ => panic!("unexpected stop reason"),
        }
        let stopped = self.event();
        assert_eq!(stopped["event"], "stopped");
        assert_eq!(stopped["reason"], reason);
        let deadline = Instant::now() + TIMEOUT;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                assert!(status.success(), "{status}");
                return;
            }
            assert!(Instant::now() < deadline, "process failed to exit");
            thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn assert_pending(event: Value) {
    assert_eq!(event["event"], "job");
    assert_eq!(event["job_id"], "orders");
    assert_eq!(event["state"], "Pending");
    assert_eq!(event["reason"], "no_available_worker");
}

#[test]
fn unregistered_workers_cannot_accept_jobs_or_change_pending_state() {
    let mut coordinator = Process::start(
        COORDINATOR,
        Path::new("../../examples/coordinator.json"),
        true,
    );
    assert_pending(coordinator.send("submit orders"));
    assert_pending(coordinator.send("status orders"));

    let second = TestConfig::new("worker", r#"{"role":"worker","node_id":"worker-2"}"#);
    let mut a = Process::start(WORKER, Path::new("../../examples/worker.json"), true);
    let mut b = Process::start(WORKER, &second.0, true);
    assert_eq!(a.send("submit orders")["reason"], "coordinator_only");
    assert_eq!(b.send("health")["registered"], false);
    assert_pending(coordinator.send("status orders"));
    a.stop("shutdown");
    assert_pending(coordinator.send("status orders"));
    coordinator.stop("shutdown");
    assert_eq!(b.send("health")["registered"], false);
    b.stop("eof");
}

#[test]
fn invalid_config_fails_closed_then_corrected_config_allows_restart() {
    let config = TestConfig::new("restart", "{}");
    for body in [
        r#"{"role":"worker","node_id":"w"}"#,
        r#"{"role":"coordinator","node_id":"bad id"}"#,
        r#"{"role":"coordinator","node_id":"c","max_pending":0}"#,
        r#"{"role":"coordinator","node_id":"c","max_pending":null}"#,
        r#"{"role":"coordinator","node_id":"c","max_pending":65537}"#,
        r#"{"role":"coordinator","node_id":"c","untrusted_field":true}"#,
        r#"{"role":"coordinator","node_id":"c","max_pending":"untrusted_field"}"#,
    ] {
        fs::write(&config.0, body).unwrap();
        let out = Command::new(COORDINATOR)
            .arg("--config")
            .arg(&config.0)
            .arg("--console")
            .output()
            .unwrap();
        assert!(!out.status.success());
        assert!(out.stdout.is_empty());
        let error: Value = serde_json::from_slice(&out.stderr).unwrap();
        assert_eq!(error["event"], "error");
        assert!(!error.to_string().contains("untrusted_field"));
    }

    fs::write(
        &config.0,
        r#"{"role":"coordinator","node_id":"c","max_pending":1}"#,
    )
    .unwrap();
    let mut coordinator = Process::start(COORDINATOR, &config.0, true);
    for (input, reason) in [
        ("submit a/b", "invalid_job_id"),
        ("invalid", "invalid_command"),
        ("untrusted_input_42", "invalid_command"),
        (&"x".repeat(4096), "line_too_long"),
    ] {
        let mut event = coordinator.send(input);
        event.as_object_mut().unwrap().remove("timestamp_ms");
        assert_eq!(
            event,
            serde_json::json!({
                "role":"coordinator", "node_id":"c", "event":"rejected", "reason":reason
            })
        );
    }
    assert_pending(coordinator.send("submit orders"));
    assert_pending(coordinator.send("submit orders"));
    assert_eq!(coordinator.send("submit other")["reason"], "queue_full");
    assert_eq!(coordinator.send("health")["pending"], 1);
    assert_pending(coordinator.send("status orders"));
    coordinator.stop("shutdown");

    let mut restarted = Process::start(COORDINATOR, &config.0, true);
    assert_eq!(restarted.send("status orders")["reason"], "job_not_found");
    restarted.stop("shutdown");
}

#[cfg(unix)]
#[test]
fn background_processes_stop_on_sigterm() {
    for (bin, config) in [
        (COORDINATOR, "../../examples/coordinator.json"),
        (WORKER, "../../examples/worker.json"),
    ] {
        Process::start(bin, Path::new(config), false).stop("signal");
    }
}
