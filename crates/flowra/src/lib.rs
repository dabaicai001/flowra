mod config;
mod console;
mod control;
mod dispatch;
mod plugin;
mod queue;

use config::Config;
pub use config::Role;
use console::{Command, PluginRef, PluginSubmit, Submit};
use dispatch::{AlgorithmRef, DEFAULT_POOL, PLUGIN, Placement, Priority, UnitResources};
use plugin::{Package, PluginError, PluginRecord};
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
    let control = config
        .control
        .map(|settings| {
            control::Control::start(
                role,
                &config.node_id,
                settings,
                &config.base,
                config.max_pending,
            )
        })
        .transpose()?;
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
    log(
        json!({"event":"started", "console":console, "max_pending":config.max_pending,
        "control_address":control.as_ref().map(|c| c.address)}),
    )?;
    for raw in rx {
        let command = match raw {
            Command::PluginSubmit(request) => {
                match prepare_plugin_submit(control.as_ref(), request) {
                    Ok(submit) => Command::Submit(submit),
                    Err(event) => {
                        log(event)?;
                        continue;
                    }
                }
            }
            other => other,
        };
        if let Some(response) = plugin_catalog_command(control.as_ref(), role, &command) {
            log(response)?;
            continue;
        }
        if command == Command::Reload {
            let response = match control.as_ref() {
                Some(connection) if connection.request_reload() => {
                    json!({"event":"worker","action":"reload","ok":true})
                }
                _ => json!({"event":"rejected","reason":"coordinator_only"}),
            };
            log(response)?;
            continue;
        }
        let has_workers = || control.as_ref().is_some_and(control::Control::has_workers);
        let dispatcher = control.as_ref().and_then(|c| c.dispatch.as_ref());
        let is_health = command == Command::Health;
        let mut response = match (command, dispatcher, &mut jobs) {
            (Command::Stop(reason), _, _) => {
                drop(control);
                return log(json!({"event":"stopped", "reason":reason}));
            }
            (Command::ReadError, _, _) => return Err("console read failed".into()),
            (Command::Invalid(reason), _, _) => json!({"event":"rejected", "reason":reason}),
            (cmd, Some(dispatch), _) => dispatch.command(&cmd)?,
            (Command::Health, _, Some(queue)) => json!({"event":"health", "pending":queue.len()}),
            (Command::Health, _, None) => json!({"event":"health", "registered":false}),
            (Command::Submit(request), _, None) => {
                json!({"event":"rejected", "reason":"coordinator_only", "job_id":request.id})
            }
            (Command::Status(id) | Command::Cancel(id), _, None) => {
                json!({"event":"rejected", "reason":"coordinator_only", "job_id":id})
            }
            (Command::PluginSubmit(_), _, _) => {
                json!({"event":"rejected", "reason":"invalid_command"})
            }
            (Command::Submit(request), _, Some(queue)) => {
                let legacy = request.units == 1
                    && request.capability == "probe"
                    && request.plugin.is_none()
                    && request.pool == DEFAULT_POOL
                    && request.placement == Placement::default()
                    && request.per_unit == UnitResources::default()
                    && request.priority == Priority::Normal
                    && request.algorithm == AlgorithmRef::default();
                if legacy {
                    queue.submit(&request.id, has_workers())
                } else {
                    json!({"event":"rejected","reason":"dispatch_unavailable","job_id":request.id})
                }
            }
            (Command::Cancel(_), _, Some(_)) => {
                json!({"event":"rejected","reason":"dispatch_unavailable"})
            }
            (Command::Status(id), _, Some(queue)) => queue.status(&id, has_workers()),
            _ => json!({"event":"rejected","reason":"invalid_command"}),
        };
        if is_health && let Some(connection) = &control {
            connection.health(role, &mut response);
        }
        log(response)?;
    }
    Err("control channel closed".into())
}

fn job_rejection(id: &str, error: PluginError) -> Value {
    json!({
        "event": "rejected",
        "job_id": id,
        "reason": error.code,
        "error": error,
    })
}

fn prepare_plugin_submit(
    control: Option<&control::Control>,
    request: PluginSubmit,
) -> Result<Submit, Value> {
    let Some(plugins) = control.and_then(|control| control.plugins.clone()) else {
        return Err(job_rejection(
            &request.id,
            PluginError::new("plugins_unavailable"),
        ));
    };
    let payload = plugin::load_payload(&request.payload)
        .map_err(|error| job_rejection(&request.id, error))?;
    let run = {
        let store = plugins
            .lock()
            .map_err(|_| job_rejection(&request.id, PluginError::new("catalog_busy")))?;
        store
            .prepare(&request.plugin.id, &request.plugin.version, &payload)
            .map_err(|error| job_rejection(&request.id, error))?
    };
    Ok(Submit {
        id: request.id,
        units: request.units,
        capability: PLUGIN.to_owned(),
        pool: request.pool,
        placement: request.placement,
        per_unit: request.per_unit,
        priority: request.priority,
        algorithm: request.algorithm,
        plugin: Some(run),
    })
}

fn plugin_catalog_command(
    control: Option<&control::Control>,
    role: Role,
    command: &Command,
) -> Option<Value> {
    match command {
        Command::PluginList => Some(plugin_list(control)),
        Command::PluginShow(spec) => Some(plugin_show(control, spec)),
        Command::PluginInstall(path) => Some(if role == Role::Coordinator {
            plugin_install(control, path)
        } else {
            plugin_role_rejection()
        }),
        Command::PluginEnable(spec) => Some(if role == Role::Coordinator {
            plugin_set_enabled(control, spec, true)
        } else {
            plugin_role_rejection()
        }),
        Command::PluginDisable(spec) => Some(if role == Role::Coordinator {
            plugin_set_enabled(control, spec, false)
        } else {
            plugin_role_rejection()
        }),
        _ => None,
    }
}

fn plugin_role_rejection() -> Value {
    json!({"event":"rejected","reason":"coordinator_only"})
}

fn plugin_failure(action: &str, error: PluginError) -> Value {
    json!({"event":"plugin","action":action,"ok":false,"error":error})
}

fn plugin_summary(record: &PluginRecord) -> Value {
    json!({
        "id": record.manifest.id,
        "name": record.manifest.name,
        "version": record.manifest.version,
        "type": record.kind().as_str(),
        "category": record.manifest.category,
        "description": record.manifest.description,
        "digest": record.artifact.digest,
        "sdkVersion": record.manifest.sdk_version,
        "permissions": record.manifest.permissions,
        "placement": record.placement(),
        "enabled": record.enabled,
        "installedAtMs": record.installed_at_ms,
    })
}

fn plugin_list(control: Option<&control::Control>) -> Value {
    let Some(plugins) = control.and_then(|control| control.plugins.clone()) else {
        return plugin_failure("list", PluginError::new("plugins_unavailable"));
    };
    let store = match plugins.lock() {
        Ok(store) => store,
        Err(_) => return plugin_failure("list", PluginError::new("catalog_busy")),
    };
    match (store.list(), store.current_revision()) {
        (Ok(records), Ok(revision)) => json!({
            "event":"plugin",
            "action":"list",
            "ok":true,
            "revision":revision,
            "plugins":records.iter().map(plugin_summary).collect::<Vec<_>>(),
        }),
        (Err(error), _) | (_, Err(error)) => plugin_failure("list", error),
    }
}

fn plugin_show(control: Option<&control::Control>, spec: &PluginRef) -> Value {
    let Some(plugins) = control.and_then(|control| control.plugins.clone()) else {
        return plugin_failure("show", PluginError::new("plugins_unavailable"));
    };
    let store = match plugins.lock() {
        Ok(store) => store,
        Err(_) => return plugin_failure("show", PluginError::new("catalog_busy")),
    };
    match (store.get(&spec.id, &spec.version), store.current_revision()) {
        (Ok(Some(record)), Ok(revision)) => json!({
            "event":"plugin",
            "action":"show",
            "ok":true,
            "revision":revision,
            "plugin":plugin_summary(&record),
            "placement":record.placement(),
            "form":record.form,
        }),
        (Ok(None), _) => plugin_failure("show", PluginError::new("plugin_not_found")),
        (Err(error), _) | (_, Err(error)) => plugin_failure("show", error),
    }
}

fn plugin_install(control: Option<&control::Control>, path: &std::path::Path) -> Value {
    let Some(plugins) = control.and_then(|control| control.plugins.clone()) else {
        return plugin_failure("install", PluginError::new("plugins_unavailable"));
    };
    let package = match Package::load(path) {
        Ok(package) => package,
        Err(error) => return plugin_failure("install", error),
    };
    let mut store = match plugins.lock() {
        Ok(store) => store,
        Err(_) => return plugin_failure("install", PluginError::new("catalog_busy")),
    };
    match store.install(package) {
        Ok((record, created)) => match store.current_revision() {
            Ok(revision) => json!({
                "event":"plugin",
                "action":"install",
                "ok":true,
                "created":created,
                "revision":revision,
                "plugin":plugin_summary(&record),
                "form":record.form,
            }),
            Err(error) => plugin_failure("install", error),
        },
        Err(error) => plugin_failure("install", error),
    }
}

fn plugin_set_enabled(
    control: Option<&control::Control>,
    spec: &PluginRef,
    enabled: bool,
) -> Value {
    let action = if enabled { "enable" } else { "disable" };
    let Some(plugins) = control.and_then(|control| control.plugins.clone()) else {
        return plugin_failure(action, PluginError::new("plugins_unavailable"));
    };
    let mut store = match plugins.lock() {
        Ok(store) => store,
        Err(_) => return plugin_failure(action, PluginError::new("catalog_busy")),
    };
    match store.set_enabled(&spec.id, &spec.version, enabled) {
        Ok(record) => match store.current_revision() {
            Ok(revision) => json!({
                "event":"plugin",
                "action":action,
                "ok":true,
                "revision":revision,
                "plugin":plugin_summary(&record),
            }),
            Err(error) => plugin_failure(action, error),
        },
        Err(error) => plugin_failure(action, error),
    }
}
