//! Single-binary Flowra blob node.
//!
//! Configuration comes from environment variables so tokens are not exposed
//! in the process argument list:
//! * `FLOWRA_BLOB_BIND` (required, e.g. `0.0.0.0:9443`)
//! * `FLOWRA_BLOB_DATA_DIR` (required, durable node data directory)
//! * `FLOWRA_BLOB_TOKEN` or `FLOWRA_BLOB_TOKEN_FILE` (required shared bearer token)
//! * `FLOWRA_BLOB_MAX_OBJECT_BYTES` (optional, default 64 MiB)
//! * `FLOWRA_BLOB_TLS_CERT_FILE` and `FLOWRA_BLOB_TLS_KEY_FILE` (optional pair)

use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;

use flowra_blob::{BlobNodeConfig, serve};

fn required_env(name: &str) -> Result<String, String> {
    std::env::var(name).map_err(|_| format!("missing required environment variable {name}"))
}

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("flowra-blob-node: {message}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<(), String> {
    let bind_text = required_env("FLOWRA_BLOB_BIND")?;
    let bind: SocketAddr = bind_text.parse().map_err(|_| {
        "FLOWRA_BLOB_BIND must be a socket address such as 0.0.0.0:9443".to_string()
    })?;
    let data_dir = PathBuf::from(required_env("FLOWRA_BLOB_DATA_DIR")?);
    let token = match std::env::var("FLOWRA_BLOB_TOKEN") {
        Ok(token) => token,
        Err(_) => {
            let token_file = required_env("FLOWRA_BLOB_TOKEN_FILE")?;
            std::fs::read_to_string(&token_file)
                .map_err(|error| format!("cannot read FLOWRA_BLOB_TOKEN_FILE: {error}"))?
                .trim()
                .to_string()
        }
    };
    let max_object_bytes = match std::env::var("FLOWRA_BLOB_MAX_OBJECT_BYTES") {
        Ok(raw) => raw
            .parse::<u64>()
            .map_err(|_| "FLOWRA_BLOB_MAX_OBJECT_BYTES must be an integer".to_string())?,
        Err(_) => 64 * 1024 * 1024,
    };
    let mut config = BlobNodeConfig::new(bind, data_dir, token);
    config.max_object_bytes = max_object_bytes;
    match (
        std::env::var("FLOWRA_BLOB_TLS_CERT_FILE").ok(),
        std::env::var("FLOWRA_BLOB_TLS_KEY_FILE").ok(),
    ) {
        (Some(cert), Some(key)) => {
            config = config.with_tls(PathBuf::from(cert), PathBuf::from(key));
        }
        (None, None) => {}
        _ => {
            return Err(
                "FLOWRA_BLOB_TLS_CERT_FILE and FLOWRA_BLOB_TLS_KEY_FILE must be set together"
                    .to_string(),
            );
        }
    }
    serve(config).await.map_err(|error| error.to_string())
}
