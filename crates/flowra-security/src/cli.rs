//! Local operator CLI for offline PKI and encrypted vault administration.
//!
//! It is callable as `flowra security ...` and never requires a running
//! Coordinator. Output is one JSON object; secret values are accepted only
//! from bounded stdin and are never printed back.

use crate::pki::{NodeRole, PkiStatus, PkiStore, certificate_identity, parse_certificate_bundle};
use crate::vault::{SecretMetadata, SecretVault, generate_key_file, load_key_file};
use serde_json::{Value, json};
use std::fs;
use std::io::{self, Read, Write};
use std::path::Path;
use std::process::ExitCode;

const MAX_STDIN_BYTES: u64 = 64 * 1024 + 2;

pub const USAGE: &str = "flowra security <command> [options]

Commands:
  pki-init DIR --name CN [--validity-days N]
  pki-show DIR
  pki-issue DIR --node ID --role coordinator|worker --dns NAME... --ip IP... [--validity-days N]
  pki-rotate-node DIR --node ID --dns NAME... --ip IP... [--validity-days N]
  pki-revoke DIR --node ID [--serial HEX]
  pki-rotate-ca DIR --name CN [--validity-days N]
  pki-retire-previous-ca DIR
  pki-verify CERT_FILE
  vault-keygen KEY_FILE
  vault-init VAULT_FILE --key-file KEY_FILE
  vault-set VAULT_FILE --key-file KEY_FILE --name NAME [--raw]   (secret from stdin)
  vault-rotate VAULT_FILE --key-file KEY_FILE --name NAME [--raw] (secret from stdin)
  vault-finalize VAULT_FILE --key-file KEY_FILE --name NAME
  vault-remove VAULT_FILE --key-file KEY_FILE --name NAME
  vault-list VAULT_FILE --key-file KEY_FILE
  vault-export VAULT_FILE --key-file KEY_FILE --name NAME --output FILE
  vault-rekey VAULT_FILE --key-file OLD_KEY --new-key-file NEW_KEY

PKI private keys are written 0600 on Unix. Keep the CA directory offline; copy
only a node's leaf/key and trust bundles to that node. Vault master keys must
come from an external key file (0600) or secret manager, never from this repo.
";

pub fn run_from_args(args: impl IntoIterator<Item = String>) -> ExitCode {
    let args: Vec<String> = args.into_iter().collect();
    match run(&args) {
        Ok(value) => {
            println!("{value}");
            ExitCode::SUCCESS
        }
        Err(reason) => {
            eprintln!("{}", json!({"ok": false, "error": reason}));
            ExitCode::from(2)
        }
    }
}

fn run(args: &[String]) -> Result<Value, String> {
    let Some(command) = args.first().map(String::as_str) else {
        return Err("missing security command; use flowra security --help".into());
    };
    if command == "--help" || command == "-h" || command == "help" {
        print!("{USAGE}");
        return Ok(json!({"ok": true, "usage": "printed"}));
    }
    let options = parse_options(&args[1..])?;
    match command {
        "pki-init" => {
            let dir = positional(&options, 0, "DIR")?;
            let name = required(&options, "--name")?;
            let days = days(&options)?;
            let pki = PkiStore::init(Path::new(&dir), &name, days * 86_400)
                .map_err(|error| error.to_string())?;
            Ok(pki_value(pki.status()))
        }
        "pki-show" => {
            let dir = positional(&options, 0, "DIR")?;
            let pki = PkiStore::open(Path::new(&dir)).map_err(|error| error.to_string())?;
            Ok(pki_value(pki.status()))
        }
        "pki-issue" => {
            let dir = positional(&options, 0, "DIR")?;
            let mut pki = PkiStore::open(Path::new(&dir)).map_err(|error| error.to_string())?;
            let node = required(&options, "--node")?;
            let role = role(required(&options, "--role")?.as_str())?;
            let dns = repeated(&options, "--dns");
            let ips = parse_ips(repeated(&options, "--ip"))?;
            let days = days(&options)?;
            let issued = pki
                .issue_node(&node, role, &dns, &ips, days * 86_400)
                .map_err(|error| error.to_string())?;
            Ok(
                json!({"ok": true, "issued": issued, "certificate": format!("{dir}/{}", issued.cert_file),
                "key": format!("{dir}/{}", issued.key_file), "trustBundle": format!("{dir}/{}", issued.trust_bundle_file)}),
            )
        }
        "pki-rotate-node" => {
            let dir = positional(&options, 0, "DIR")?;
            let mut pki = PkiStore::open(Path::new(&dir)).map_err(|error| error.to_string())?;
            let node = required(&options, "--node")?;
            let dns = repeated(&options, "--dns");
            let ips = parse_ips(repeated(&options, "--ip"))?;
            let days = days(&options)?;
            let issued = pki
                .rotate_node(&node, &dns, &ips, days * 86_400)
                .map_err(|error| error.to_string())?;
            Ok(
                json!({"ok": true, "issued": issued, "certificate": format!("{dir}/{}", issued.cert_file),
                "key": format!("{dir}/{}", issued.key_file), "trustBundle": format!("{dir}/{}", issued.trust_bundle_file)}),
            )
        }
        "pki-revoke" => {
            let dir = positional(&options, 0, "DIR")?;
            let mut pki = PkiStore::open(Path::new(&dir)).map_err(|error| error.to_string())?;
            let node = required(&options, "--node")?;
            let revocation = match optional(&options, "--serial") {
                Some(serial) => pki
                    .revoke_serial(&node, &serial)
                    .map_err(|error| error.to_string())?,
                None => pki.revoke_node(&node).map_err(|error| error.to_string())?,
            };
            Ok(json!({"ok": true, "revoked": revocation}))
        }
        "pki-rotate-ca" => {
            let dir = positional(&options, 0, "DIR")?;
            let mut pki = PkiStore::open(Path::new(&dir)).map_err(|error| error.to_string())?;
            let name = required(&options, "--name")?;
            let days = days(&options)?;
            let serial = pki
                .rotate_ca(&name, days * 86_400)
                .map_err(|error| error.to_string())?;
            Ok(
                json!({"ok": true, "caSerial": serial, "previousCaSerial": pki.status().previous_ca_serial}),
            )
        }
        "pki-retire-previous-ca" => {
            let dir = positional(&options, 0, "DIR")?;
            let mut pki = PkiStore::open(Path::new(&dir)).map_err(|error| error.to_string())?;
            pki.retire_previous_ca()
                .map_err(|error| error.to_string())?;
            Ok(pki_value(pki.status()))
        }
        "pki-verify" => {
            let cert_file = positional(&options, 0, "CERT_FILE")?;
            let bytes =
                fs::read(&cert_file).map_err(|_| "cannot read certificate file".to_owned())?;
            let bundle = parse_certificate_bundle(&bytes).map_err(|error| error.to_string())?;
            let identities: Vec<_> = bundle
                .iter()
                .map(|der| certificate_identity(der))
                .collect::<Result<Vec<_>, _>>()
                .map_err(|error| error.to_string())?;
            Ok(json!({"ok": true, "certificates": identities}))
        }
        "vault-keygen" => {
            let path = positional(&options, 0, "KEY_FILE")?;
            generate_key_file(Path::new(&path)).map_err(|error| error.to_string())?;
            Ok(json!({"ok": true, "keyFile": path, "algorithm": "aes-256-gcm-external-key"}))
        }
        "vault-init" => {
            let path = positional(&options, 0, "VAULT_FILE")?;
            let key_path = required(&options, "--key-file")?;
            let key = load_key_file(Path::new(&key_path)).map_err(|error| error.to_string())?;
            let vault =
                SecretVault::create(Path::new(&path), &key).map_err(|error| error.to_string())?;
            Ok(json!({"ok": true, "vault": path, "secrets": vault.list()}))
        }
        "vault-set" => vault_update(&options, false),
        "vault-rotate" => vault_update(&options, true),
        "vault-finalize" => {
            let (mut vault, path) = open_vault(&options)?;
            let name = required(&options, "--name")?;
            let metadata = vault.finalize(&name).map_err(|error| error.to_string())?;
            Ok(json!({"ok": true, "vault": path, "secret": metadata}))
        }
        "vault-remove" => {
            let (mut vault, path) = open_vault(&options)?;
            let name = required(&options, "--name")?;
            vault.remove(&name).map_err(|error| error.to_string())?;
            Ok(json!({"ok": true, "vault": path, "removed": name}))
        }
        "vault-list" => {
            let (vault, path) = open_vault(&options)?;
            Ok(json!({"ok": true, "vault": path, "secrets": vault.list()}))
        }
        "vault-export" => {
            let (vault, path) = open_vault(&options)?;
            let name = required(&options, "--name")?;
            let output = required(&options, "--output")?;
            let secret = vault.get(&name).map_err(|error| error.to_string())?;
            let mut open = fs::OpenOptions::new();
            open.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                open.mode(0o600);
            }
            let mut file = open.open(&output).map_err(|_| {
                "cannot create secret output file (must not already exist)".to_owned()
            })?;
            let write_result = file
                .write_all(secret.as_bytes())
                .and_then(|_| file.flush())
                .and_then(|_| file.sync_all());
            drop(file);
            if write_result.is_err() {
                let _ = fs::remove_file(&output);
                return Err("cannot write exported secret file".into());
            }
            Ok(json!({
                "ok": true, "vault": path, "secret": name,
                "output": output, "bytes": secret.as_bytes().len()
            }))
        }
        "vault-rekey" => {
            let path = positional(&options, 0, "VAULT_FILE")?;
            let old_key_path = required(&options, "--key-file")?;
            let new_key_path = required(&options, "--new-key-file")?;
            let old_key =
                load_key_file(Path::new(&old_key_path)).map_err(|error| error.to_string())?;
            let new_key =
                load_key_file(Path::new(&new_key_path)).map_err(|error| error.to_string())?;
            let mut vault =
                SecretVault::open(Path::new(&path), &old_key).map_err(|error| error.to_string())?;
            vault.rekey(&new_key).map_err(|error| error.to_string())?;
            Ok(json!({"ok": true, "vault": path, "secrets": vault.list()}))
        }
        _ => Err(format!("unknown security command '{command}'")),
    }
}

fn vault_update(options: &Options, rotate: bool) -> Result<Value, String> {
    let (mut vault, path) = open_vault(options)?;
    let name = required(options, "--name")?;
    let raw = options
        .values
        .iter()
        .any(|(key, value)| key == "--raw" && value == "true");
    let secret = read_secret_stdin(raw)?;
    let metadata: SecretMetadata = if rotate {
        vault
            .rotate(&name, &secret)
            .map_err(|error| error.to_string())?
    } else {
        vault
            .set(&name, &secret)
            .map_err(|error| error.to_string())?
    };
    Ok(json!({"ok": true, "vault": path, "secret": metadata}))
}

fn open_vault(options: &Options) -> Result<(SecretVault, String), String> {
    let path = positional(options, 0, "VAULT_FILE")?;
    let key_path = required(options, "--key-file")?;
    let key = load_key_file(Path::new(&key_path)).map_err(|error| error.to_string())?;
    let vault = SecretVault::open(Path::new(&path), &key).map_err(|error| error.to_string())?;
    Ok((vault, path))
}

fn read_secret_stdin(raw: bool) -> Result<Vec<u8>, String> {
    let mut bytes = Vec::new();
    io::stdin()
        .take(MAX_STDIN_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| "cannot read secret from stdin".to_owned())?;
    if bytes.len() as u64 > MAX_STDIN_BYTES {
        return Err("secret on stdin exceeds 64 KiB".into());
    }
    if !raw {
        if bytes.last() == Some(&b'\n') {
            bytes.pop();
        }
        if bytes.last() == Some(&b'\r') {
            bytes.pop();
        }
    }
    if bytes.is_empty() {
        return Err("secret on stdin is empty".into());
    }
    Ok(bytes)
}

fn pki_value(status: PkiStatus) -> Value {
    json!({"ok": true, "status": status})
}

fn role(value: &str) -> Result<NodeRole, String> {
    match value {
        "coordinator" => Ok(NodeRole::Coordinator),
        "worker" => Ok(NodeRole::Worker),
        _ => Err("--role must be coordinator or worker".into()),
    }
}

fn parse_ips(values: Vec<String>) -> Result<Vec<std::net::IpAddr>, String> {
    values
        .into_iter()
        .map(|value| {
            value
                .parse()
                .map_err(|_| format!("invalid IP address '{value}'"))
        })
        .collect()
}

fn days(options: &Options) -> Result<u64, String> {
    let days = match optional(options, "--validity-days") {
        Some(value) => value
            .parse::<u64>()
            .ok()
            .filter(|value| (1..=3650).contains(value))
            .ok_or_else(|| "--validity-days must be 1..=3650".to_owned())?,
        None => 365,
    };
    Ok(days)
}

#[derive(Default)]
struct Options {
    flags: Vec<String>,
    values: Vec<(String, String)>,
}

fn parse_options(args: &[String]) -> Result<Options, String> {
    let mut options = Options::default();
    let mut index = 0;
    while index < args.len() {
        let arg = &args[index];
        if arg.starts_with("--") {
            if arg == "--raw" {
                options.values.push((arg.clone(), "true".into()));
                index += 1;
                continue;
            }
            let value = args
                .get(index + 1)
                .ok_or_else(|| format!("option {arg} requires a value"))?;
            if value.starts_with("--") && arg != "--name" {
                return Err(format!("option {arg} requires a value"));
            }
            options.values.push((arg.clone(), value.clone()));
            index += 2;
        } else {
            options.flags.push(arg.clone());
            index += 1;
        }
    }
    Ok(options)
}

fn positional(options: &Options, index: usize, name: &str) -> Result<String, String> {
    options
        .flags
        .get(index)
        .cloned()
        .ok_or_else(|| format!("missing {name} argument"))
}

fn required(options: &Options, key: &str) -> Result<String, String> {
    optional(options, key).ok_or_else(|| format!("missing required option {key}"))
}

fn optional(options: &Options, key: &str) -> Option<String> {
    options
        .values
        .iter()
        .rev()
        .find(|(name, _)| name == key)
        .map(|(_, value)| value.clone())
}

fn repeated(options: &Options, key: &str) -> Vec<String> {
    let mut output = Vec::new();
    for (name, value) in &options.values {
        if name == key {
            output.extend(
                value
                    .split(',')
                    .map(str::trim)
                    .filter(|part| !part.is_empty())
                    .map(ToOwned::to_owned),
            );
        }
    }
    output
}
