#![recursion_limit = "256"]

mod cli;
mod config;
mod console;
mod control;
pub mod deploy;
mod dispatch;
mod host;
mod leadership;
mod management;
pub mod output;
pub mod plan;
mod plugin;
mod queue;
mod runtime;
mod storage;
mod studio;
use flowra_security::transport;

use config::Config;
pub use config::Role;
use console::Command;
use queue::PendingJobs;
use runtime::Runtime;
use serde_json::{Value, json};
use std::io::{self, Write};
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::{Arc, Mutex, mpsc};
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

pub fn run_cli() -> ExitCode {
    cli::run()
}

pub fn run_studio() -> ExitCode {
    studio::run()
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

fn config_summary(
    role: Role,
    config: &Config,
    control_configured: bool,
    plugins_configured: bool,
) -> Value {
    json!({
        "nodeId": config.node_id,
        "role": role,
        "deploymentMode": config.mode.as_str(),
        "maxPending": config.max_pending,
        "controlConfigured": control_configured,
        "pluginsConfigured": plugins_configured,
        "management": config.management.as_ref().map(|settings| json!({
            "identities": settings.identities.iter().map(|(name, identity)| json!({
                "identity": name,
                "role": identity.role.as_str(),
            })).collect::<Vec<_>>(),
            "confirmationTtlMs": settings.confirmation_ttl_ms,
            "store": settings.store,
            "checkpointDir": settings.checkpoint_dir,
            "discovery": settings.discovery_path(std::path::Path::new(""), &config.node_id),
        })),
        "security": {
            "nodeId": config.node_id,
            "deploymentMode": config.mode.as_str(),
            "loopbackAllowed": config.mode == flowra_security::Mode::Development,
            "controlMutualTls": control_configured,
            "managementTls": config.management.as_ref().is_some_and(|settings| settings.tls.is_some()),
            "vaultConfigured": config.management.as_ref().is_some_and(|settings| settings.vault.is_some()),
            "secretBackedIdentities": config.management.as_ref().map_or(0, |settings| settings.identities.values().filter(|identity| identity.token_secret.is_some()).count()),
        },
    })
}

fn start(role: Role) -> Result<(), String> {
    let Some((mut config, console)) = options(role)? else {
        return Ok(());
    };
    let (tx, rx) = mpsc::sync_channel(32);
    let signal = tx.clone();
    let stopping = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop = stopping.clone();
    ctrlc::set_handler(move || {
        stop.store(true, std::sync::atomic::Ordering::Release);
        let _ = signal.send(Command::Stop("signal"));
    })
    .map_err(|e| format!("install signal handler: {e}"))?;
    config.preflight_candidate()?;
    let shared = config
        .storage
        .as_ref()
        .map(|settings| {
            storage::SharedBackend::open(
                settings,
                &config.base,
                config.mode,
                config.management.as_ref(),
                (role == Role::Coordinator).then_some(leadership::Candidate {
                    node: &config.node_id,
                    ttl_ms: config.coordinator_lease_ms.unwrap_or(9000),
                    stopping: &stopping,
                }),
            )
            .map(Arc::new)
        })
        .transpose()?;
    config.preflight_candidate()?;
    let jobs = Arc::new(Mutex::new(config.max_pending.map(PendingJobs::new)));
    let control = config
        .control
        .take()
        .map(|settings| {
            control::Control::start(
                role,
                &config.node_id,
                settings,
                &config.base,
                config.max_pending,
                config.mode,
                shared.clone(),
            )
        })
        .transpose()?
        .map(Arc::new);
    if console {
        let console_tx = tx.clone();
        std::thread::Builder::new()
            .name("console".into())
            .spawn(move || console::listen(console_tx))
            .map_err(|e| format!("start console: {e}"))?;
    }
    let mut summary = config_summary(
        role,
        &config,
        control.is_some(),
        control.as_ref().is_some_and(|c| c.plugins.is_some()),
    );
    if let Some(leader) = shared.as_ref().and_then(|s| s.leadership.as_ref()) {
        summary["leadership"] = leader.summary();
    }
    let runtime = Arc::new(Runtime {
        role,
        node_id: config.node_id.clone(),
        control: control.clone(),
        jobs,
        shutdown: tx.clone(),
        config_summary: summary,
        sync_wake: Mutex::new(None),
    });
    let management = if let Some(settings) = config.management.clone() {
        Some(management::start(
            runtime.clone(),
            settings,
            &config.base,
            &config.node_id,
            role,
            config.mode,
            shared.clone(),
        )?)
    } else {
        None
    };
    let node_id = config.node_id.clone();
    let log = |mut event: Value| -> Result<(), String> {
        event["role"] = json!(role);
        event["node_id"] = json!(node_id);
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
    log(
        json!({"event":"started", "console":console, "max_pending":config.max_pending,
        "control_address":control.as_ref().map(|c| c.address),
        "management_address":management.as_ref().map(|handle| handle.address),
        "management_api":management.as_ref().map(|handle| handle.metrics.snapshot())}),
    )?;
    for command in rx {
        match command {
            Command::Stop(reason) => {
                drop(management);
                drop(runtime);
                drop(control);
                if let Some(shared) = &shared {
                    shared.resign()?;
                }
                log(json!({"event":"stopped", "reason":reason}))?;
                return Ok(());
            }
            Command::ReadError => return Err("console read failed".into()),
            other => {
                let response = runtime.execute(other)?;
                log(response)?;
            }
        }
    }
    Err("control channel closed".into())
}
