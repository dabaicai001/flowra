//! Offline production inventory expansion. Never creates credentials, starts
//! nodes, modifies a live directory or defaults to development storage.
use crate::{Role, config::Config};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    net::{IpAddr, SocketAddr},
    path::Path,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Inventory {
    coordinators: BTreeMap<String, IpAddr>,
    workers: BTreeMap<String, IpAddr>,
    #[serde(default)]
    plugin_versions: BTreeMap<String, Vec<String>>,
    domain: String,
    postgres: String,
    s3: String,
    bucket: String,
    prefix: String,
    roles: BTreeMap<String, String>,
    ports: Option<[u16; 3]>,
    region: Option<String>,
    database: Option<String>,
    user: Option<String>,
    postgres_port: Option<u16>,
}
fn label(s: &str) -> bool {
    (1..=58).contains(&s.len())
        && s.bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-')
        && !s.starts_with('-')
        && !s.ends_with('-')
        && !matches!(s, "nul" | "con" | "prn" | "aux")
        && !(s.len() == 4
            && (s.starts_with("com") || s.starts_with("lpt"))
            && s.as_bytes()[3].is_ascii_digit())
}
fn render(inv: Inventory) -> Result<BTreeMap<String, Vec<u8>>, String> {
    let [control, management, data] = inv.ports.unwrap_or([18502, 18501, 18500]);
    let nodes = inv.coordinators.iter().chain(inv.workers.iter());
    let mut ids = BTreeSet::new();
    let mut addresses = BTreeSet::new();
    if !(1..=5).contains(&inv.coordinators.len())
        || !(1..=32).contains(&inv.workers.len())
        || !inv.domain.split('.').all(label)
        || inv.domain.len() > 180
        || [control, management, data].contains(&0)
        || BTreeSet::from([control, management, data]).len() != 3
        || inv.postgres_port == Some(0)
        || inv.prefix.is_empty()
        || inv.roles.keys().any(|id| !label(id))
    {
        return Err("invalid cluster inventory".into());
    }
    for (id, versions) in &inv.plugin_versions {
        if !inv.workers.contains_key(id) {
            return Err("plugin_versions references unknown Worker".into());
        }
        crate::plugin::PluginStore::parse_selection(versions)?;
    }
    for (id, ip) in nodes.clone() {
        if !label(id)
            || !ids.insert(id.clone())
            || !addresses.insert(ip)
            || flowra_security::validate_connect(
                SocketAddr::new(*ip, control),
                flowra_security::Mode::Production,
            )
            .is_err()
            || (inv.workers.contains_key(id) && !ids.insert(format!("data-{id}")))
        {
            return Err("invalid node name or address".into());
        }
    }
    let url = openidconnect::reqwest::Url::parse(&inv.s3).map_err(|_| "invalid S3 endpoint")?;
    if url.scheme() != "https"
        || url.path() != "/"
        || url.query().is_some()
        || url.fragment().is_some()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err("S3 requires HTTPS origin".into());
    }
    flowra_security::validate_remote_host(
        url.host_str().ok_or("missing S3 host")?,
        flowra_security::Mode::Production,
        false,
    )?;
    let server = |id: &str| format!("{id}.{}", inv.domain);
    let addr = |ip: &IpAddr, port| SocketAddr::new(*ip, port).to_string();
    let endpoints: Vec<_> = inv
        .coordinators
        .iter()
        .map(|(id, ip)| json!({"server_name":server(id),"server_id":id,"address":addr(ip,control)}))
        .collect();
    let mut peers = BTreeMap::new();
    let mut workers = BTreeMap::new();
    for (id, ip) in &inv.workers {
        let peer = format!("data-{id}");
        peers.insert(peer.clone(),json!({"address":addr(ip,data),"serverName":server(&peer),"trust":format!("pki/nodes/{peer}.trust.pem")}));
        workers.insert(id, format!("pki/nodes/{id}.trust.pem"));
    }
    let identities = inv
        .roles
        .iter()
        .map(|(id, role)| (id, json!({"role":role,"tokenSecret":format!("{id}-token")})))
        .collect::<BTreeMap<_, _>>();
    let storage = json!({
      "metadata":{"backend":"postgres","host":inv.postgres,"port":inv.postgres_port.unwrap_or(5432),
        "user":inv.user.as_deref().unwrap_or("flowra"),"database":inv.database.as_deref().unwrap_or("flowra"),
        "password_secret":"metadata-password","ssl_mode":"verify_full"},
      "objects":{"backend":"s3","endpoint":inv.s3,"region":inv.region.as_deref().unwrap_or("us-east-1"),
        "bucket":inv.bucket,"prefix":inv.prefix,"access_key_secret":"objects-access","secret_key_secret":"objects-secret"},
      "vault":"vault.json","vault_key_file":"master.key","cache_dir":"storage-cache",
      "audit":{"hot_events":100,"max_events":10000,"dry_run":true},"migrate":false
    });
    let credentials = |id: &str| {
        json!({"ca":"pki/ca-bundle.pem","certificate":format!("pki/nodes/{id}.der"),
        "key":format!("pki/nodes/{id}.key"),"revocations":"pki/pki.json"})
    };
    let mut output = BTreeMap::new();
    for (id, ip) in nodes {
        let mut settings = credentials(id);
        settings["production"] = json!(true);
        settings["plugins"] = json!("plugins");
        let role = if inv.coordinators.contains_key(id) {
            settings["address"] = json!(addr(ip, control));
            settings["workers"] = json!(workers);
            Role::Coordinator
        } else {
            settings
                .as_object_mut()
                .unwrap()
                .extend(endpoints[0].as_object().unwrap().clone());
            settings["alternates"] = json!(&endpoints[1..]);
            if let Some(versions) = inv.plugin_versions.get(id) {
                settings["plugin_versions"] = json!(versions);
            }
            settings["native_policy"] = json!("policy.json");
            settings["resources"] = json!({"slots":1,"capabilities":["plugin"],"pool":"default","labels":{},"cpuMillis":2000,"memoryMiB":1024});
            settings["transfer"] = json!("transfer.json");
            let mut transfer = credentials(&format!("data-{id}"));
            transfer["node"] = json!(format!("data-{id}"));
            transfer["peers"] = json!(peers);
            transfer["cacheBytes"] = json!(67108864);
            transfer["inFlightBytes"] = json!(16777216);
            transfer["timeoutMs"] = json!(2000);
            transfer["ttlSeconds"] = json!(300);
            output.insert(format!("{id}/transfer.json"), encode(&transfer)?);
            Role::Worker
        };
        let management = json!({"address":addr(ip,management),"identities":identities,"vault":"vault.json","vaultKeyFile":"master.key",
            "tls":{"ca":settings["ca"],"certificate":settings["certificate"],"key":settings["key"],"serverName":server(id)}});
        let value = json!({"node_id":id,"role":role,"mode":"production","control":settings,"management":management,"storage":storage});
        let bytes = encode(&value)?;
        let parsed: Config =
            serde_json::from_slice(&bytes).map_err(|_| "invalid generated configuration")?;
        parsed
            .management
            .ok_or("missing management")?
            .validate(parsed.mode)?;
        parsed
            .storage
            .ok_or("missing storage")?
            .validate(Path::new("."), parsed.mode)?;
        output.insert(format!("{id}/node.json"), bytes);
    }
    Ok(output)
}
fn encode(v: &Value) -> Result<Vec<u8>, String> {
    let bytes = serde_json::to_vec_pretty(v).map_err(|_| "cannot encode")?;
    if bytes.len() > 16384 {
        return Err("generated configuration exceeds 16 KiB".into());
    }
    Ok(bytes)
}

pub fn generate(inventory: &Path, output: &Path) -> Result<usize, String> {
    let bytes = crate::transport::load_file(inventory)?;
    let files = render(serde_json::from_slice(&bytes).map_err(|_| "invalid inventory JSON")?)?;
    fs::create_dir(output).map_err(|_| "output must be a new directory")?;
    for (file, body) in &files {
        let path = output.join(file);
        fs::create_dir_all(path.parent().unwrap()).map_err(|_| "cannot create node directory")?;
        fs::write(path, body).map_err(|_| "cannot write configuration")?;
    }
    fs::write(output.join("READY"), b"1\n").map_err(|_| "incomplete configuration")?;
    Ok(files.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    const SAMPLE: &str = include_str!("../../../examples/production/cluster.json");
    #[test]
    fn production_inventory_expands_and_rejects_overwrite() {
        let tmp = tempfile::tempdir().unwrap();
        let input = tmp.path().join("cluster.json");
        let dest = tmp.path().join("nodes");
        fs::write(&input, SAMPLE).unwrap();
        assert_eq!(generate(&input, &dest).unwrap(), 5);
        assert!(generate(&input, &dest).is_err());
        for (id, role) in [
            ("coord-a", Role::Coordinator),
            ("worker-a", Role::Worker),
            ("worker-b", Role::Worker),
        ] {
            let config = Config::load(role, Some(&dest.join(id).join("node.json"))).unwrap();
            assert!(config.mode.is_production() && config.storage.is_some());
        }
        let mut inventory: Inventory = serde_json::from_str(SAMPLE).unwrap();
        inventory
            .plugin_versions
            .insert("worker-a".into(), vec!["org.example.count@1.0.1".into()]);
        let rendered = render(inventory).unwrap();
        let worker: Value = serde_json::from_slice(&rendered["worker-a/node.json"]).unwrap();
        assert_eq!(
            worker["control"]["plugin_versions"][0],
            "org.example.count@1.0.1"
        );
        let mut inventory: Inventory = serde_json::from_str(SAMPLE).unwrap();
        inventory.plugin_versions.insert("unknown".into(), vec![]);
        assert!(render(inventory).is_err());
        for (from, to) in [
            ("192.0.2.11", "127.0.0.1"),
            ("worker-a", ".."),
            ("https:", "http:"),
            ("admin", "viewer"),
            ("worker-b", "data-worker-a"),
        ] {
            assert!(render(serde_json::from_str(&SAMPLE.replace(from, to)).unwrap()).is_err());
        }
    }
}
