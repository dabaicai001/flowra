mod cluster;

use flowra_plugin_api::CatalogEntry;
use std::{env, fs, path::Path, process::ExitCode};

fn load(path: &Path) -> Result<CatalogEntry, String> {
    let read = |file: &str| {
        let path = path.join(file);
        fs::read_to_string(&path).map_err(|e| format!("{}: {e}", path.display()))
    };
    flowra_plugin_api::describe(&read("plugin.toml")?, &read("schema.json")?)
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = env::args().skip(1).collect();
    match args.as_slice() {
        [cmd, path] if cmd == "inspect" => {
            println!("{}", serde_json::to_string_pretty(&load(Path::new(path))?)?);
        }
        [cmd, addr, plugins @ ..] if cmd == "coordinator" && !plugins.is_empty() => cluster::coordinate(addr, plugins)?,
        [cmd, addr, id, paths @ ..] if cmd == "worker" && !paths.is_empty() => {
            cluster::work(addr, id, paths)?;
        }
        _ => return Err("usage: flowra inspect <dir> | coordinator <bind-addr> <plugin-id@version>... | worker <coordinator-addr> <worker-id> <dir>...".into()),
    }
    Ok(())
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}
