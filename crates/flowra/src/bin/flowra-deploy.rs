use std::{path::Path, process::ExitCode};
fn main() -> ExitCode {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    if args.len() != 2 {
        eprintln!("Usage: flowra-deploy CLUSTER.json NEW_DIRECTORY");
        return ExitCode::from(2);
    }
    match flowra::deploy::generate(Path::new(&args[0]), Path::new(&args[1])) {
        Ok(count) => {
            println!("{}", serde_json::json!({"ok":true,"files":count}));
            ExitCode::SUCCESS
        }
        Err(message) => {
            eprintln!("{}", serde_json::json!({"ok":false,"error":message}));
            ExitCode::FAILURE
        }
    }
}
