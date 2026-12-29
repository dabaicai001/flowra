//! Managed CDC exports. Separate native executables isolate source and target credentials.
use super::{
    Client, Deserialize, NativePlugin, NativeRequest, PluginError, Result, Session, Value,
    batch_digest, json, profile,
};
use flowra_mysql_sink::TargetFence;
use flowra_mysql_source::{
    HandleStore,
    profile::{ObjectsSource, StateSource, resolve_storage},
};
use format::{Change, Encoder, Format, Schema};
use std::time::{Duration, SystemTime};
use tokio::runtime::Runtime;

mod format;
mod mirror;
pub type Mirror = Resident<mirror::Mirror>;
mod postgres;
mod sink;

pub struct Resident<T> {
    runtime: Runtime,
    connection: Option<(String, T)>,
}
pub type PostgresCdc = Resident<postgres::Source>;
pub type KafkaSink = Resident<sink::Target>;

trait Adapter: Sized + Send + 'static {
    async fn open(name: &str) -> Result<Self>;
    async fn run(&mut self, request: NativeRequest) -> Result<Value>;
}

impl<T: Adapter> NativePlugin for Resident<T> {
    fn create() -> std::result::Result<Self, PluginError> {
        Ok(Self {
            runtime: tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .map_err(|_| PluginError::new("runtime_unavailable"))?,
            connection: None,
        })
    }
    fn handle(&mut self, req: NativeRequest) -> std::result::Result<Value, PluginError> {
        let slot = &mut self.connection;
        let result = self.runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(55), async {
                let name = req.config["profile"]
                    .as_str()
                    .filter(|v| profile::identifier(v))
                    .ok_or("invalid_profile")?;
                if slot.as_ref().is_none_or(|(key, _)| key != name) {
                    *slot = Some((name.to_owned(), T::open(name).await?));
                }
                slot.as_mut().ok_or("missing_profile")?.1.run(req).await
            })
            .await
            .unwrap_or(Err("connector_timeout"))
        });
        if result.is_err() {
            *slot = None;
        }
        result.map_err(PluginError::new)
    }
}
fn valid_handle(s: &str) -> bool {
    s.len() == 32
        && s.bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
}
const FEED: &str = "ordered-feed-v1";
const LOG: &str = "snapshot-log-v1";
