use super::*;
use flowra_security::vault::{SecretVault, load_key_file};
use std::{
    fs,
    io::Read,
    path::{Path, PathBuf},
    sync::Arc,
};

#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Database {
    host: String,
    port: u16,
    database: String,
    #[serde(skip_serializing)]
    ca: PathBuf,
    user_secret: String,
    password_secret: String,
    /// Certificate DNS name when the MySQL server certificate is issued for
    /// a name that differs from the reachable address. PostgreSQL verifies
    /// the address itself and ignores this optional field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    server_name: Option<String>,
}

#[derive(Deserialize, serde::Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Endpoint {
    Kafka {
        brokers: Vec<String>,
        #[serde(skip_serializing)]
        ca: PathBuf,
        #[serde(skip_serializing)]
        certificate: PathBuf,
        key_secret: String,
        topic: String,
        partition: i32,
    },
    Postgres {
        source: Database,
    },
    Doris {
        host: String,
        port: u16,
        database: String,
        table: String,
        ca: PathBuf,
        user_secret: String,
        password_secret: String,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Profile {
    pub stream: String,
    pub batches: Database,
    pub endpoint: Endpoint,
    pub worker: Option<crate::worker::Policy>,
}

pub fn read(path: &Path) -> Result<Vec<u8>> {
    if !path.is_absolute() {
        return Err("absolute_path_required");
    }
    let mut data = Vec::new();
    fs::File::open(path)
        .and_then(|f| f.take(1048577).read_to_end(&mut data))
        .map_err(|_| "profile_unavailable")?;
    if data.len() > 1048576 {
        return Err("profile_too_large");
    }
    Ok(data)
}

pub fn profile(name: &str) -> Result<(Profile, SecretVault)> {
    let (profile, vault) = named::<Profile>("streams", name)?;
    if !identifier(&profile.stream) {
        return Err("invalid_stream");
    }
    Ok((profile, vault))
}

pub fn named<T: serde::de::DeserializeOwned>(
    section: &str,
    name: &str,
) -> Result<(T, SecretVault)> {
    let path = |var: &str| {
        std::env::var_os(var)
            .map(PathBuf::from)
            .filter(|p| p.is_absolute())
            .ok_or("path_missing")
    };
    let mut doc: Value = serde_json::from_slice(&read(&path("FLOWRA_NATIVE_PROFILES")?)?)
        .map_err(|_| "invalid_profiles")?;
    let profile: T =
        serde_json::from_value(doc[section][name].take()).map_err(|_| "unknown_profile")?;
    let key = load_key_file(&path("FLOWRA_VAULT_KEY_FILE")?).map_err(|_| "vault_unavailable")?;
    let vault = SecretVault::open(&path("FLOWRA_VAULT")?, &key).map_err(|_| "vault_unavailable")?;
    Ok((profile, vault))
}

pub fn identifier(s: &str) -> bool {
    (1..=63).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

pub fn secret(vault: &SecretVault, key: &str) -> Result<String> {
    let v = vault.get(key).map_err(|_| "secret_unavailable")?;
    String::from_utf8(v.as_bytes().to_vec()).map_err(|_| "secret_invalid")
}

pub fn remote(host: &str, port: u16) -> Result<()> {
    if port == 0
        || host
            .bytes()
            .any(|c| !c.is_ascii_alphanumeric() && !matches!(c, b'.' | b'-'))
    {
        return Err("invalid_endpoint");
    }
    flowra_security::validate_remote_host(host, flowra_security::Mode::Production, false)
        .map_err(|_| "invalid_endpoint")
}

fn tls(ca: &Path, auth: Option<(&Path, String)>) -> Result<rustls::ClientConfig> {
    let certs = |p: &Path| {
        rustls_pemfile::certs(&mut read(p)?.as_slice())
            .collect::<std::io::Result<Vec<_>>>()
            .map_err(|_| "invalid_certificate")
    };
    let mut roots = rustls::RootCertStore::empty();
    for cert in certs(ca)? {
        roots.add(cert).map_err(|_| "invalid_ca")?;
    }
    if roots.is_empty() {
        return Err("invalid_ca");
    }
    let cfg = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(|_| "tls_configuration")?
    .with_root_certificates(roots);
    if let Some((certificate, pem)) = auth {
        let key = rustls_pemfile::private_key(&mut pem.as_bytes())
            .map_err(|_| "invalid_key")?
            .ok_or("missing_key")?;
        cfg.with_client_auth_cert(certs(certificate)?, key)
            .map_err(|_| "invalid_identity")
    } else {
        Ok(cfg.with_no_client_auth())
    }
}

impl Database {
    pub fn mysql(&self, vault: &SecretVault) -> Result<mysql_async::Pool> {
        remote(&self.host, self.port)?;
        if !identifier(&self.database) || !self.ca.is_absolute() {
            return Err("invalid_database");
        }
        let mut config = flowra_store::MySqlConfig::new(
            self.host.clone(),
            self.port,
            secret(vault, &self.user_secret)?,
            secret(vault, &self.password_secret)?,
            self.database.clone(),
        );
        config.root_ca = Some(self.ca.clone());
        config.server_name = Some(
            self.server_name
                .as_deref()
                .filter(|name| !name.is_empty())
                .unwrap_or(&self.host)
                .to_owned(),
        );
        config.ssl_mode = flowra_store::MySqlSslMode::VerifyFull;
        flowra_mysql_source::binlog::build_config_pool(&config, 2).map_err(|_| "invalid_database")
    }
    pub async fn connect(&self, vault: &SecretVault) -> Result<tokio_postgres::Client> {
        remote(&self.host, self.port)?;
        let connector = tokio_postgres_rustls::MakeRustlsConnect::new(tls(&self.ca, None)?);
        let (client, connection) = tokio_postgres::Config::new()
            .host(&self.host)
            .port(self.port)
            .dbname(&self.database)
            .user(secret(vault, &self.user_secret)?)
            .password(secret(vault, &self.password_secret)?)
            .ssl_mode(tokio_postgres::config::SslMode::Require)
            .connect_timeout(std::time::Duration::from_secs(5))
            .options("-c search_path=pg_catalog -c statement_timeout=15000")
            .connect(connector)
            .await
            .map_err(|_| "database_connection")?;
        tokio::spawn(async move {
            let _ = connection.await;
        });
        Ok(client)
    }
}

impl Endpoint {
    pub async fn connect(&self, vault: &SecretVault) -> Result<Session> {
        match self {
            Self::Kafka {
                brokers,
                topic,
                partition,
                certificate,
                key_secret,
                ca,
            } => {
                if brokers.is_empty()
                    || brokers.len() > 32
                    || *partition < 0
                    || topic.is_empty()
                    || topic.len() > 249
                {
                    return Err("invalid_partition");
                }
                for broker in brokers {
                    let (host, port) = broker.rsplit_once(':').ok_or("invalid_endpoint")?;
                    remote(host, port.parse().map_err(|_| "invalid_endpoint")?)?;
                }
                let tls = tls(ca, Some((certificate, secret(vault, key_secret)?)))?;
                let client = rskafka::client::ClientBuilder::new(brokers.clone())
                    .tls_config(Arc::new(tls))
                    .max_message_size(4 * 1024 * 1024)
                    .build()
                    .await
                    .map_err(|_| "broker_unavailable")?;
                let client = client
                    .partition_client(
                        topic.clone(),
                        *partition,
                        rskafka::client::partition::UnknownTopicHandling::Error,
                    )
                    .await
                    .map_err(|_| "partition_unavailable")?;
                Ok(Session::Kafka(Box::new(client), *partition))
            }
            Self::Postgres { source } => Ok(Session::Postgres(source.connect(vault).await?)),
            Self::Doris {
                host,
                port,
                table,
                database,
                user_secret,
                password_secret,
                ca,
            } => {
                remote(host, *port)?;
                if !identifier(database) || !identifier(table) {
                    return Err("invalid_target");
                }
                let url = format!("https://{host}:{port}/api/{database}/{table}/_stream_load");
                let ca = reqwest::Certificate::from_pem(&read(ca)?).map_err(|_| "invalid_ca")?;
                let client = reqwest::Client::builder()
                    .https_only(true)
                    .tls_built_in_root_certs(false)
                    .add_root_certificate(ca)
                    .no_proxy()
                    .redirect(reqwest::redirect::Policy::none())
                    .timeout(std::time::Duration::from_secs(25))
                    .build()
                    .map_err(|_| "invalid_client")?;
                Ok(Session::Doris {
                    client,
                    url,
                    user: secret(vault, user_secret)?,
                    password: secret(vault, password_secret)?,
                })
            }
        }
    }
}
