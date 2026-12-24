use flowra_security::pki::{NodeRole, PkiStore};
use serde_json::json;
use std::fs::{self, DirBuilder};
use std::io::Write;
use std::net::{IpAddr, Ipv4Addr};
use std::path::Path;

// Isolated fixtures only. Never overwrite an existing directory or store the CA key.
pub fn generate(dir: &Path, port: u16, dispatch: bool) -> Result<(), Box<dyn std::error::Error>> {
    let builder = DirBuilder::new();
    #[cfg(unix)]
    let mut builder = builder;
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder.create(dir)?;
    let mut pki = PkiStore::init(&dir.join("pki"), "Flowra development CA", 86_400)?;
    let loopback = [IpAddr::V4(Ipv4Addr::LOCALHOST)];
    pki.issue_node(
        "coordinator",
        NodeRole::Coordinator,
        &["localhost".to_owned()],
        &loopback,
        86_400,
    )?;
    pki.issue_node(
        "worker-a",
        NodeRole::Worker,
        &["exchange.flowra.invalid".to_owned()],
        &loopback,
        86_400,
    )?;
    pki.issue_node(
        "worker-b",
        NodeRole::Worker,
        &["exchange.flowra.invalid".to_owned()],
        &loopback,
        86_400,
    )?;
    fs::copy(dir.join("pki/ca.der"), dir.join("ca.der"))?;
    for name in ["coordinator", "worker-a", "worker-b"] {
        fs::copy(
            dir.join("pki/nodes").join(format!("{name}.der")),
            dir.join(format!("{name}.der")),
        )?;
        fs::copy(
            dir.join("pki/nodes").join(format!("{name}.key")),
            dir.join(format!("{name}.key")),
        )?;
        fs::copy(
            dir.join("pki/nodes").join(format!("{name}.trust.pem")),
            dir.join(format!("{name}.trust.pem")),
        )?;
    }
    let mut admin = fs::OpenOptions::new();
    admin.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        admin.mode(0o600);
    }
    admin
        .open(dir.join("admin.token"))?
        .write_all(token_hex()?.as_bytes())?;
    let mut viewer = fs::OpenOptions::new();
    viewer.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        viewer.mode(0o600);
    }
    viewer
        .open(dir.join("viewer.token"))?
        .write_all(token_hex()?.as_bytes())?;

    for name in ["coordinator", "worker-a", "worker-b"] {
        let server = name == "coordinator";
        let certificate = format!("{name}.der");
        let key = format!("{name}.key");
        let mut config = json!({
            "role": if server { "coordinator" } else { "worker" },
            "node_id": name,
            "mode": "development",
            "control": {
                "address": format!("127.0.0.1:{port}"),
                "ca": "ca.der",
                "certificate": certificate,
                "key": key
            },
            "management": {
                "address": "127.0.0.1:0",
                "store": "management.sqlite",
                "confirmationTtlMs": 60000,
                "identities": {
                    "admin": {"role": "admin", "tokenFile": "admin.token"},
                    "viewer": {"role": "viewer", "tokenFile": "viewer.token"}
                }
            }
        });
        if server {
            config["control"]["workers"] = json!({
                "worker-a": "worker-a.trust.pem",
                "worker-b": "worker-b.trust.pem"
            });
        }
        if dispatch {
            config["control"]["plugins"] = json!("plugins");
            if server {
                config["control"]["job_store"] = json!("jobs.sqlite");
            } else {
                let (extra, zone) = if name == "worker-a" {
                    ("alpha", "east")
                } else {
                    ("beta", "west")
                };
                let peer = if name == "worker-a" {
                    "worker-b"
                } else {
                    "worker-a"
                };
                config["control"]["exchange"] = json!({
                    "peers": { (peer): format!("{peer}.trust.pem") },
                    "batch_records": 128,
                    "consume_delay_ms": 0
                });
                config["control"]["resources"] = json!({
                    "slots": 2,
                    "capabilities": ["probe", extra, "exchange", "plugin"],
                    "pool": "default",
                    "labels": {"tier": "dev", "zone": zone},
                    "cpuMillis": 2000,
                    "memoryMiB": 2048
                });
            }
        }
        fs::write(
            dir.join(format!("{name}.json")),
            serde_json::to_vec_pretty(&config)?,
        )?;
    }
    Ok(())
}

fn token_hex() -> Result<String, Box<dyn std::error::Error>> {
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).map_err(|_| "randomness unavailable")?;
    let mut text = String::with_capacity(64);
    for byte in bytes {
        use std::fmt::Write;
        write!(&mut text, "{byte:02x}")?;
    }
    Ok(text)
}
