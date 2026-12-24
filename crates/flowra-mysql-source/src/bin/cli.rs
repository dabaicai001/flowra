//! Small operator/automation entry point for the Rust source connector.
//! It uses the same library as the native plugin and resolves credentials
//! only from the vault/profile environment variables.

use flowra_mysql_source::{Connector, Limits, load_profile};
use serde_json::json;

fn arg(args: &[String], index: usize) -> Result<&str, String> {
    args.get(index)
        .map(String::as_str)
        .ok_or_else(|| "missing argument".to_owned())
}

async fn run() -> Result<String, String> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let command = arg(&args, 0)?;
    let profile_name = arg(&args, 1)?;
    let profile = load_profile(profile_name).map_err(|error| error.code)?;
    let connector = Connector::open(profile).await.map_err(|error| error.code)?;
    let limits = Limits::default();
    let output = match command {
        "discover" => {
            let table = args
                .get(2)
                .map(String::as_str)
                .filter(|value| !value.is_empty());
            connector
                .discover(table, None, &limits)
                .await
                .map_err(|error| error.code)?
        }
        "snapshot" => {
            let table = arg(&args, 2)?;
            let snapshot_id = arg(&args, 3)?;
            let cdc = args
                .get(4)
                .map(String::as_str)
                .filter(|value| !value.is_empty());
            connector
                .snapshot(table, snapshot_id, cdc, &limits)
                .await
                .map_err(|error| error.code)?
                .result
        }
        "verify" => {
            let handle_id = arg(&args, 2)?;
            let handle = connector
                .store()
                .get_handle(handle_id)
                .await
                .map_err(|error| error.code)?;
            let rows = connector
                .snapshot_rows(&handle)
                .await
                .map_err(|error| error.code)?;
            let changes = connector
                .change_rows(&handle)
                .await
                .map_err(|error| error.code)?;
            json!({
                "handle": handle.handle,
                "rowCount": rows.len(),
                "changeCount": changes.len(),
                "position": handle.position,
                "shards": handle.shards.len(),
            })
        }
        other => return Err(format!("unknown command: {other}")),
    };
    serde_json::to_string(&output).map_err(|_| "encode_failed".to_owned())
}

fn main() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("tokio runtime");
    match runtime.block_on(run()) {
        Ok(output) => println!("{output}"),
        Err(error) => {
            eprintln!("{}", json!({"ok": false, "error": error}));
            std::process::exit(1);
        }
    }
}
