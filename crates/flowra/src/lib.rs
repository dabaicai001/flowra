mod config;
mod console;
mod queue;

use config::Config;
pub use config::Role;
use console::Command;
use queue::PendingJobs;
use serde_json::{Value, json};
use std::io::{self, Write};
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::mpsc;
use std::time::{SystemTime, UNIX_EPOCH};

const USAGE: &str = "[--config PATH] [--console]
  --config PATH  Load a JSON configuration file
  --console      Read local commands from stdin (EOF stops the process)
  --help         Show this help
  Press Ctrl+C to stop";

pub fn run(role: Role) -> ExitCode {
    match start(role) {
        Ok(()) => ExitCode::SUCCESS,
        Err(reason) => {
            eprintln!("{}", json!({"event":"error", "role":role, "reason":reason}));
            ExitCode::FAILURE
        }
    }
}

fn options(role: Role) -> Result<Option<(Config, bool)>, String> {
    let mut args = std::env::args_os().skip(1);
    let mut path = None;
    let mut console = false;
    while let Some(arg) = args.next() {
        match arg.to_str() {
            Some("--help" | "-h") => {
                println!("{role:?} {USAGE}");
                return Ok(None);
            }
            Some("--console") if !console => console = true,
            Some("--config") if path.is_none() => {
                path = Some(PathBuf::from(args.next().ok_or("missing --config path")?));
            }
            _ => return Err("unknown or duplicate option, see --help".into()),
        }
    }
    Ok(Some((Config::load(role, path.as_deref())?, console)))
}

fn commands(console: bool) -> Result<mpsc::Receiver<Command>, String> {
    let (tx, rx) = mpsc::sync_channel(8);
    let signal = tx.clone();
    ctrlc::set_handler(move || {
        let _ = signal.send(Command::Stop("signal"));
    })
    .map_err(|e| format!("install signal handler: {e}"))?;
    if console {
        std::thread::Builder::new()
            .name("console".into())
            .spawn(move || console::listen(tx))
            .map_err(|e| format!("start console: {e}"))?;
    }

    Ok(rx)
}

fn start(role: Role) -> Result<(), String> {
    let Some((config, console)) = options(role)? else {
        return Ok(());
    };
    let mut jobs = config.max_pending.map(PendingJobs::new);
    let rx = commands(console)?;
    let log = |mut event: Value| -> Result<(), String> {
        event["role"] = json!(role);
        event["node_id"] = json!(config.node_id);
        event["timestamp_ms"] = json!(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis()
        );
        let mut out = io::stdout().lock();
        writeln!(out, "{event}")
            .and_then(|_| out.flush())
            .map_err(|e| format!("write log: {e}"))
    };
    log(json!({"event":"started", "console":console, "max_pending":config.max_pending}))?;
    for command in rx {
        let response = match (command, &mut jobs) {
            (Command::Stop(reason), _) => return log(json!({"event":"stopped", "reason":reason})),
            (Command::ReadError, _) => return Err("console read failed".into()),
            (Command::Invalid(reason), _) => json!({"event":"rejected", "reason":reason}),
            (Command::Health, Some(queue)) => json!({"event":"health", "pending":queue.len()}),
            (Command::Health, None) => json!({"event":"health", "registered":false}),
            (Command::Submit(id) | Command::Status(id), None) => {
                json!({"event":"rejected", "reason":"coordinator_only", "job_id":id})
            }
            (Command::Submit(id), Some(queue)) => queue.submit(&id),
            (Command::Status(id), Some(queue)) => queue.status(&id),
        };
        log(response)?;
    }
    Err("control channel closed".into())
}
