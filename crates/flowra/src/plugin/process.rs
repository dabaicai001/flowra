//! Opt-in, trusted source helpers. A catalog install alone grants no execution.
//! Only an operator-controlled policy outside the package can authorize bytes.
use super::runtime_registry::RuntimeLoad;
use super::{PluginArtifact, PluginError, PluginKind, runtime};
use flowra_plugin_sdk::Request;
use serde::Deserialize;
use serde_json::Value;
use std::{fs::File, io::Read, path::PathBuf, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::Command,
    sync::oneshot,
    task::JoinHandle,
};

pub(crate) type Response = Result<Value, PluginError>;
pub(crate) enum Execution {
    Ready(Value),
    Pending(JoinHandle<()>, oneshot::Receiver<Response>),
}

// A Worker has at most eight slots. Even simultaneous Inspect replies plus
// one synchronous WASM result must fit the 128 KiB control frame.
pub(super) const MAX_REPLY: usize = 8 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Policy {
    plugin: PluginArtifact,
    python: PathBuf,
    profiles: PathBuf,
}

fn denied(kind: PluginKind) -> PluginError {
    PluginError::new(match kind {
        PluginKind::Sink => "process_sink_denied",
        _ => "process_source_denied",
    })
}

fn failed(kind: PluginKind) -> impl Fn(std::io::Error) -> PluginError {
    move |_| {
        PluginError::new(match kind {
            PluginKind::Sink => "sink_process_failed",
            _ => "source_process_failed",
        })
    }
}

impl Policy {
    pub fn authorized(kind: PluginKind, plugin: &PluginArtifact) -> Result<Self, PluginError> {
        let variable = match kind {
            PluginKind::Source => "FLOWRA_SOURCE_POLICY",
            PluginKind::Sink => "FLOWRA_SINK_POLICY",
            PluginKind::Transform => return Err(denied(kind)),
        };
        let path = std::env::var_os(variable).ok_or_else(|| denied(kind))?;
        let mut bytes = Vec::new();
        File::open(path)
            .map_err(|_| denied(kind))?
            .take(65537)
            .read_to_end(&mut bytes)
            .map_err(|_| denied(kind))?;
        if bytes.len() > 65536 {
            return Err(denied(kind));
        }
        let policies: Vec<Self> = serde_json::from_slice(&bytes).map_err(|_| denied(kind))?;
        policies
            .into_iter()
            .find(|p| {
                &p.plugin == plugin
                    && p.python.is_absolute()
                    && p.python.is_file()
                    && p.profiles.is_absolute()
                    && p.profiles.is_file()
            })
            .ok_or_else(|| denied(kind))
    }

    pub fn start(
        self,
        bytes: Vec<u8>,
        request: Request,
        kind: PluginKind,
        mut load: RuntimeLoad,
    ) -> Result<Execution, PluginError> {
        let input =
            serde_json::to_vec(&request).map_err(|_| PluginError::new("invalid_request"))?;
        let (tx, rx) = oneshot::channel();
        let task = tokio::spawn(async move {
            let result = tokio::time::timeout(
                Duration::from_secs(60),
                self.run(bytes, input, request.operation, kind, &mut load),
            )
            .await
            .unwrap_or_else(|_| {
                Err(PluginError::new(match kind {
                    PluginKind::Sink => "sink_timeout",
                    _ => "source_timeout",
                }))
            });
            match &result {
                Ok(_) => load.complete(),
                Err(error) => load.fail(&error.code),
            }
            let _ = tx.send(result);
        });
        Ok(Execution::Pending(task, rx))
    }

    async fn run(
        self,
        bytes: Vec<u8>,
        input: Vec<u8>,
        operation: String,
        kind: PluginKind,
        load: &mut RuntimeLoad,
    ) -> Response {
        // Execute the verified in-memory bytes. Never re-open a mutable package
        // path, inherit the Worker's credentials or pass user data on argv.
        let bootstrap = r#"import io, os, sys, threading
if sys.platform == "linux":
    import resource
    resource.setrlimit(resource.RLIMIT_CPU, (30, 30))
    resource.setrlimit(resource.RLIMIT_AS, (268435456, 268435456))
source = sys.stdin.buffer.read(int(sys.argv[1]))
request = sys.stdin.buffer.read(int(sys.argv[2]))
if len(source) != int(sys.argv[1]) or len(request) != int(sys.argv[2]):
    sys.exit(1)
# Keep a liveness pipe even if a platform launcher starts another interpreter.
parent = sys.stdin
sys.stdin = io.TextIOWrapper(io.BytesIO(request), encoding="utf-8")
def watch_parent():
    os.read(parent.fileno(), 1)
    os._exit(1)
threading.Thread(target=watch_parent, daemon=True).start()
exec(compile(source, 'plugin.py', 'exec'), {'__name__': '__main__'})
"#;
        let mut command = Command::new(self.python);
        command.env_clear();
        #[cfg(windows)]
        if let Some(root) = std::env::var_os("SystemRoot") {
            command.env("SystemRoot", root);
        }
        let mut child = command
            .args(["-I", "-B", "-c", bootstrap])
            .arg(bytes.len().to_string())
            .arg(input.len().to_string())
            .env(
                match kind {
                    PluginKind::Sink => "FLOWRA_SINK_PROFILES",
                    _ => "FLOWRA_SOURCE_PROFILES",
                },
                self.profiles,
            )
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .map_err(failed(kind))?;
        let pid = child.id();
        let instance = pid.and_then(|pid| load.process_started(pid, "legacy-python-helper"));
        let mut stdin = child.stdin.take().expect("piped stdin");
        stdin.write_all(&bytes).await.map_err(failed(kind))?;
        stdin.write_all(&input).await.map_err(failed(kind))?;
        // Hold stdin open until completion so a dead Worker also stops the helper.
        let mut output = Vec::new();
        child
            .stdout
            .take()
            .expect("piped stdout")
            .take(MAX_REPLY as u64 + 1)
            .read_to_end(&mut output)
            .await
            .map_err(failed(kind))?;
        if output.len() > MAX_REPLY {
            return Err(PluginError::new("response_too_large"));
        }
        if !child.wait().await.map_err(failed(kind))?.success() {
            return Err(failed(kind)(std::io::Error::other("plugin helper exited")));
        }
        let result = runtime::decode_response(&output)?;
        runtime::validate_result(kind, &operation, &result)?;
        if serde_json::to_vec(&result).map_or(true, |v| v.len() > MAX_REPLY) {
            return Err(PluginError::new("response_too_large"));
        }
        if let Some(instance) = instance {
            load.finish_instance(instance, None, Some(1), "exited");
        }
        Ok(result)
    }
}
