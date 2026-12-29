use super::{Process, WORKER, start_cluster, wait_health};
use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

const STUDIO: &str = env!("CARGO_BIN_EXE_flowra-studio");
const FLOWRA: &str = env!("CARGO_BIN_EXE_flowra");

struct StudioProcess {
    child: Child,
    base: String,
}

impl Drop for StudioProcess {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn start_studio(dir: &Path) -> StudioProcess {
    studio_as(dir, "admin")
}

fn studio_as(dir: &Path, identity: &str) -> StudioProcess {
    let mut child = Command::new(STUDIO)
        .arg("--config")
        .arg(dir.join("coordinator.json"))
        .args([
            "--development",
            "--listen",
            "127.0.0.1:0",
            "--identity",
            identity,
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    let event: Value = serde_json::from_str(&line).unwrap();
    assert_eq!(event["event"], "studio_started", "{event}");
    let base = event["address"].as_str().unwrap().to_owned();
    StudioProcess { child, base }
}

fn http_raw(method: &str, base: &str, path: &str, body: Option<&Value>) -> (u16, Vec<u8>) {
    let address = base.strip_prefix("http://").unwrap();
    let mut stream = TcpStream::connect(address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let bytes = body
        .map(|value| serde_json::to_vec(value).unwrap())
        .unwrap_or_default();
    let mut request =
        format!("{method} {path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n");
    if body.is_some() {
        request.push_str("Content-Type: application/json\r\n");
    }
    request.push_str(&format!("Content-Length: {}\r\n\r\n", bytes.len()));
    stream.write_all(request.as_bytes()).unwrap();
    stream.write_all(&bytes).unwrap();
    stream.flush().unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).unwrap();
    let split = response
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .unwrap();
    let head = String::from_utf8_lossy(&response[..split]);
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .unwrap();
    (status, response[split + 4..].to_vec())
}

fn http_json(method: &str, base: &str, path: &str, body: Option<&Value>) -> (u16, Value) {
    let (status, bytes) = http_raw(method, base, path, body);
    let value = serde_json::from_slice(&bytes).unwrap_or_else(|error| {
        panic!(
            "response is not JSON ({error}): {}",
            String::from_utf8_lossy(&bytes)
        )
    });
    (status, value)
}

fn flowra(dir: &Path, args: &[&str], input: Option<&Value>) -> (i32, Value) {
    let mut command = Command::new(FLOWRA);
    command
        .arg("--config")
        .arg(dir.join("coordinator.json"))
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .stdin(if input.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        });
    let mut child = command.spawn().unwrap();
    if let Some(input) = input {
        child
            .stdin
            .as_mut()
            .unwrap()
            .write_all(&serde_json::to_vec(input).unwrap())
            .unwrap();
    }
    let output = child.wait_with_output().unwrap();
    let value: Value = serde_json::from_slice(&output.stdout).unwrap_or_else(|_| {
        panic!(
            "flowra stdout: {} stderr: {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        )
    });
    (output.status.code().unwrap_or(-1), value)
}

fn examples() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../examples/plugins/normalize")
}

fn install_normalize(dir: &Path, request_id: &str) {
    let (code, value) = flowra(
        dir,
        &[
            "invoke",
            "plugins.install",
            "--request-id",
            request_id,
            "--json",
        ],
        Some(&json!({"path": examples()})),
    );
    assert_eq!(code, 0, "{value}");
}

fn preview_spec(records: Value) -> Value {
    json!({
        "plugin": {"id": "org.flowra.example.normalize", "version": "0.1.0"},
        "config": {"column": "name"},
        "input": {"records": records}
    })
}

#[test]
fn scheduling_snapshots_and_permissions() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let mut coordinator = start_cluster(&dir, true);
    let admin = start_studio(&dir);
    let viewer = studio_as(&dir, "viewer");
    let _worker = Process::start(WORKER, &dir.join("worker-a.json"), true);
    wait_health(&mut coordinator, |v| v["workers"]["worker-a"].is_object());
    let (_, options) = http_json("GET", &viewer.base, "/api/v1/studio", None);
    let defaults = &options["result"]["schedulingDefaults"];
    assert_eq!(defaults["algorithm"]["version"], "1");
    assert_eq!(options["result"]["algorithms"].as_array().unwrap().len(), 4);
    let path = "/api/v1/jobs/placement-preview";
    let invalid = json!({"algorithm":{"id":"spread","version":"9"}});
    let (status, error) = http_json("POST", &viewer.base, path, Some(&invalid));
    assert_eq!(status, 400, "{error}");
    assert_eq!(error["error"]["code"], "unsupported_algorithm");
    let mut spec = defaults.clone();
    spec["placement"] = json!({"mode":"preferred","workerIds":["worker-b"]});
    let (status, trial) = http_json("POST", &viewer.base, path, Some(&spec));
    assert_eq!(status, 200, "{trial}");
    assert_eq!(trial["result"]["assignments"][0]["worker"], "worker-a");
    assert_eq!(
        trial["result"]["assignments"][0]["fallback"],
        "preferred_unavailable"
    );
    assert_eq!(trial["result"]["candidates"][1]["reason"], "offline");
    spec["jobId"] = json!("trial");
    let (code, cli) = flowra(
        &dir,
        &["--identity", "viewer", "jobs", "validate"],
        Some(&spec),
    );
    assert_eq!(code, 0, "{cli}");
    assert_eq!(cli["result"]["candidates"], trial["result"]["candidates"]);
    assert_eq!(cli["result"]["assignments"], trial["result"]["assignments"]);
    let (_, jobs) = flowra(&dir, &["resources", "list", "job"], None);
    assert_eq!(jobs["result"]["items"], json!([]));
    let draft = json!({"id":"example","name":"example","nodes":[],"scheduling":defaults});
    for (url, input) in [
        ("/api/v1/drafts", draft.clone()),
        (
            "/api/v1/jobs/preview",
            json!({"requestId":"viewer-preview","priority":"critical"}),
        ),
    ] {
        let (status, denied) = http_json("POST", &viewer.base, url, Some(&input));
        assert_eq!(status, 403, "{denied}");
        assert_eq!(denied["error"]["code"], "permission_denied");
    }
    for (key, value) in [
        ("algorithm", json!({"id":"balanced","version":"2"})),
        ("placement", json!({"mode":"required"})),
        ("perUnit", json!({"slots":0,"cpuMillis":100,"memoryMiB":10})),
    ] {
        let mut bad = draft.clone();
        bad["scheduling"][key] = value;
        let (status, rejected) = http_json("POST", &admin.base, "/api/v1/drafts", Some(&bad));
        assert_eq!(status, 400, "{rejected}");
        assert_eq!(rejected["error"]["path"], format!("/scheduling/{key}"));
    }
    spec["placement"]["mode"] = json!("required");
    for level in ["low", "high"] {
        spec["priority"] = json!(level);
        spec["jobId"] = json!(level);
        let (code, saved) = flowra(
            &dir,
            &["jobs", "submit", "--request-id", level],
            Some(&spec),
        );
        assert_eq!(code, 0, "{saved}");
        assert_eq!(saved["result"]["reason"], "placement_unavailable");
    }
    let (status, queue) = http_json("GET", &viewer.base, "/api/v1/scheduling/queue", None);
    assert_eq!(status, 200, "{queue}");
    assert_eq!(queue["result"]["items"][0]["job_id"], "high");
    assert_eq!(queue["result"]["items"][1]["position"], 2);
    let (code, page) = flowra(
        &dir,
        &["invoke", "jobs.queue"],
        Some(&json!({"cursor":"1"})),
    );
    assert_eq!(code, 0, "{page}");
    assert_eq!(page["result"]["items"][0]["job_id"], "low");
    assert_eq!(page["result"]["items"][0]["effectivePriority"], "low");
}

#[test]
fn catalog_resources_and_drafts_keep_configuration() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let c = start_cluster(&dir, true);
    let studio = start_studio(&dir);
    install_normalize(&dir, "studio-install");

    let (status, index) = http_raw("GET", &studio.base, "/", None);
    assert_eq!(status, 200);
    let html = String::from_utf8(index).unwrap();
    assert!(html.contains("Flowra Studio"));
    assert!(html.contains("/assets/app.js"));
    assert!(!html.contains("admin.token"));
    let (status, js) = http_raw("GET", &studio.base, "/assets/app.js", None);
    assert_eq!(status, 200);
    assert!(String::from_utf8(js).unwrap().contains("apiRequest"));
    let (status, css) = http_raw("GET", &studio.base, "/assets/app.css", None);
    assert_eq!(status, 200);
    assert!(String::from_utf8(css).unwrap().contains(".builder-grid"));

    let (status, boot) = http_json("GET", &studio.base, "/api/v1/studio", None);
    assert_eq!(status, 200, "{boot}");
    assert_eq!(boot["result"]["target"]["identity"], "admin");
    assert_eq!(boot["result"]["caller"]["role"], "admin");
    assert_eq!(boot["result"]["target"]["role"], "coordinator");

    let (status, plugins) = http_json("GET", &studio.base, "/api/v1/plugins", None);
    assert_eq!(status, 200, "{plugins}");
    assert_eq!(plugins["result"]["revision"], 1);
    assert_eq!(
        plugins["result"]["items"][0]["id"],
        "org.flowra.example.normalize"
    );
    assert_eq!(plugins["result"]["items"][0]["enabled"], true);
    let encoded = "org.flowra.example.normalize%400.1.0";
    let (status, detail) = http_json(
        "GET",
        &studio.base,
        &format!("/api/v1/plugins/{encoded}"),
        None,
    );
    assert_eq!(status, 200, "{detail}");
    assert_eq!(
        detail["result"]["resource"]["form"]["fields"][0]["key"],
        "column"
    );
    assert_eq!(
        detail["result"]["resource"]["form"]["fields"][0]["component"],
        "column-select"
    );
    assert_eq!(
        detail["result"]["resource"]["form"]["fields"][1]["default"],
        "clean_name"
    );

    let (status, created) = http_json(
        "POST",
        &studio.base,
        "/api/v1/drafts",
        Some(&json!({
            "name": "F06 草稿",
            "nodes": [{
                "id": "node-1",
                "plugin": {"id":"org.flowra.example.normalize","version":"0.1.0"},
                "config": {
                    "column": "name",
                    "output": "",
                    "extra": 0,
                    "flag": false,
                    "nested": {"keep": true}
                },
                "position": {"x": 10, "y": 20}
            }],
            "edges": []
        })),
    );
    assert_eq!(status, 200, "{created}");
    let draft = created["result"].clone();
    let draft_id = draft["id"].as_str().unwrap().to_owned();
    assert_eq!(draft["revision"], 1);
    assert_eq!(draft["nodes"][0]["plugin"]["version"], "0.1.0");
    assert_eq!(draft["nodes"][0]["config"]["output"], "");
    assert_eq!(draft["nodes"][0]["config"]["extra"], 0);
    assert_eq!(draft["nodes"][0]["config"]["flag"], false);
    assert_eq!(draft["nodes"][0]["config"]["nested"]["keep"], true);
    assert_eq!(draft["nodes"][0]["position"]["y"], 20.0);

    let update = json!({
        "name": "F06 草稿（已编辑）",
        "nodes": draft["nodes"],
        "edges": draft["edges"],
        "expectedRevision": 1
    });
    let (status, saved) = http_json(
        "PUT",
        &studio.base,
        &format!("/api/v1/drafts/{draft_id}"),
        Some(&update),
    );
    assert_eq!(status, 200, "{saved}");
    assert_eq!(saved["result"]["revision"], 2);
    assert_eq!(saved["result"]["name"], "F06 草稿（已编辑）");
    assert_eq!(saved["result"]["nodes"][0]["config"]["output"], "");
    assert_eq!(saved["result"]["nodes"][0]["config"]["extra"], 0);

    // A stale expectedRevision cannot overwrite the newer draft.
    let (status, conflict) = http_json(
        "PUT",
        &studio.base,
        &format!("/api/v1/drafts/{draft_id}"),
        Some(&update),
    );
    assert_eq!(status, 409, "{conflict}");
    assert_eq!(conflict["error"]["code"], "draft_conflict");
    let (status, reopened) = http_json(
        "GET",
        &studio.base,
        &format!("/api/v1/drafts/{draft_id}"),
        None,
    );
    assert_eq!(status, 200);
    assert_eq!(reopened["result"]["resource"]["revision"], 2);
    assert_eq!(reopened["result"]["resource"]["name"], "F06 草稿（已编辑）");
    assert_eq!(
        reopened["result"]["resource"]["nodes"][0]["config"]["flag"],
        false
    );

    let (status, listed) = http_json("GET", &studio.base, "/api/v1/drafts", None);
    assert_eq!(status, 200);
    assert_eq!(listed["result"]["items"].as_array().unwrap().len(), 1);
    assert_eq!(listed["result"]["items"][0]["revision"], 2);
    assert_eq!(listed["result"]["items"][0]["nodeCount"], 1);
    assert!(listed["result"]["items"][0].get("nodes").is_none());

    // AI/CLI reaches the same draft store through the shared management API.
    let (code, ai_list) = flowra(&dir, &["resources", "list", "draft", "--json"], None);
    assert_eq!(code, 0, "{ai_list}");
    assert_eq!(ai_list["result"]["items"][0]["id"], draft_id);
    let (status, nodes) = http_json("GET", &studio.base, "/api/v1/nodes", None);
    assert_eq!(status, 200);
    assert_eq!(nodes["result"]["items"], json!([]));

    let delete_path = format!("/api/v1/drafts/{draft_id}/delete");
    let viewer = studio_as(&dir, "viewer");
    let delete = json!({"expectedRevision":2,"requestId":"delete-draft-2"});
    assert_eq!(
        http_json(
            "POST",
            &viewer.base,
            &delete_path,
            Some(&json!({"expectedRevision":2}))
        )
        .0,
        403
    );
    assert_eq!(
        http_json(
            "POST",
            &studio.base,
            &delete_path,
            Some(&json!({"expectedRevision":1}))
        )
        .0,
        409
    );
    let (status, deleted) = http_json("POST", &studio.base, &delete_path, Some(&delete));
    assert_eq!(status, 200, "{deleted}");
    assert_eq!(deleted["result"]["deleted"], true);
    assert_eq!(
        http_json("POST", &studio.base, &delete_path, Some(&delete)).1["replayed"],
        true
    );
    assert_eq!(
        http_json(
            "GET",
            &studio.base,
            &format!("/api/v1/drafts/{draft_id}"),
            None
        )
        .0,
        404
    );
    c.stop("shutdown");
    // Studio survives a Coordinator outage and keeps serving the shell while
    // clearly reporting that the management API is unavailable.
    let (status, offline) = http_json("GET", &studio.base, "/api/v1/studio", None);
    assert_eq!(status, 503, "{offline}");
    assert_eq!(offline["error"]["code"], "service_unavailable");
    assert_eq!(offline["error"]["kind"], "unavailable");
    let (status, index) = http_raw("GET", &studio.base, "/", None);
    assert_eq!(status, 200);
    assert!(String::from_utf8(index).unwrap().contains("Flowra Studio"));
    drop(studio);
}

#[test]
fn preview_runs_on_matching_worker_and_waits_for_recovery() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let mut c = start_cluster(&dir, true);
    let mut worker = Process::start(WORKER, &dir.join("worker-a.json"), true);
    wait_health(&mut c, |v| v["workers"]["worker-a"].is_object());
    let _ = wait_health(&mut worker, |v| v["lease"]["execution"].is_object());
    let studio = start_studio(&dir);

    // The Worker registered before the plugin existed, so its registered
    // plugin snapshot is stale until reload.
    install_normalize(&dir, "preview-install");
    let (status, before) = http_json("GET", &studio.base, "/api/v1/plugins", None);
    assert_eq!(status, 200);
    let revision_before = before["result"]["revision"].clone();
    let spec = preview_spec(json!([{"id": 1, "name": "  Ada  "}]));

    let (status, validated) = http_json("POST", &studio.base, "/api/v1/jobs/validate", Some(&spec));
    assert_eq!(status, 200, "{validated}");
    assert_eq!(validated["result"]["valid"], true);
    assert_eq!(validated["result"]["wouldStart"], false);
    assert_eq!(validated["result"]["waitReason"], "plugin_unavailable");

    let too_many = preview_spec(Value::Array(
        (0..101)
            .map(|id| json!({"id": id, "name": "  Ada  "}))
            .collect(),
    ));
    let (status, limited) = http_json(
        "POST",
        &studio.base,
        "/api/v1/jobs/preview",
        Some(
            &json!({"requestId": "preview-limit", "plugin": too_many["plugin"], "config": too_many["config"], "input": too_many["input"]}),
        ),
    );
    assert_eq!(status, 400, "{limited}");
    assert_eq!(limited["error"]["code"], "preview_limit_exceeded");
    assert_eq!(limited["error"]["path"], "/input/records");

    let mut preview_request = spec.clone();
    preview_request["requestId"] = json!("preview-1");
    let (status, submitted) = http_json(
        "POST",
        &studio.base,
        "/api/v1/jobs/preview",
        Some(&preview_request),
    );
    assert_eq!(status, 200, "{submitted}");
    let execution_id = submitted["executionId"].clone();
    let job = submitted["result"].clone();
    let job_id = job["job_id"].as_str().unwrap().to_owned();
    let run_id = job["run_id"].as_str().unwrap().to_owned();
    assert!(job_id.starts_with("preview-"));
    assert_eq!(job["state"], "Pending");
    assert_eq!(job["reason"], "plugin_unavailable");
    assert_eq!(job["assignments"], json!([]));
    assert_eq!(job["plugin"]["version"], "0.1.0");

    // The preview is a scheduled job waiting for a matching Worker; it does
    // not occupy a slot and is retried/replayed by the same request key.
    let (status, waiting) = http_json("GET", &studio.base, &format!("/api/v1/jobs/{job_id}"), None);
    assert_eq!(status, 200, "{waiting}");
    assert_eq!(waiting["result"]["resource"]["state"], "Pending");
    assert_eq!(
        waiting["result"]["resource"]["reason"],
        "plugin_unavailable"
    );
    let (status, replayed) = http_json(
        "POST",
        &studio.base,
        "/api/v1/jobs/preview",
        Some(&preview_request),
    );
    assert_eq!(status, 200, "{replayed}");
    assert_eq!(replayed["replayed"], true);
    assert_eq!(replayed["executionId"], execution_id);
    assert_eq!(replayed["result"]["job_id"], job_id);
    assert_eq!(
        flowra(&dir, &["resources", "list", "job", "--json"], None).1["result"]["items"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    // Installing the plugin does not silently change a running Worker's
    // registration. `reload` refreshes its snapshot; the already-waiting
    // preview is then scheduled and completes on that Worker.
    let reloaded = worker.send("reload");
    assert_eq!(reloaded["ok"], true, "{reloaded}");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let (status, nodes) = http_json("GET", &studio.base, "/api/v1/nodes", None);
        assert_eq!(status, 200);
        let registered = nodes["result"]["items"][0]["resources"]["plugins"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        if registered.iter().any(|plugin| plugin["version"] == "0.1.0") {
            assert_eq!(registered[0]["digest"].as_str().unwrap().len(), 64);
            break;
        }
        assert!(Instant::now() < deadline, "worker did not reload: {nodes}");
        thread::sleep(Duration::from_millis(40));
    }

    let deadline = Instant::now() + Duration::from_secs(10);
    let completed = loop {
        let (status, response) =
            http_json("GET", &studio.base, &format!("/api/v1/jobs/{job_id}"), None);
        assert_eq!(status, 200);
        if response["result"]["resource"]["state"] == "Completed" {
            break response["result"]["resource"].clone();
        }
        assert!(
            Instant::now() < deadline,
            "preview did not complete: {response}"
        );
        thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(completed["result"]["records"][0]["clean_name"], "Ada");
    assert_eq!(completed["plugin"]["version"], "0.1.0");
    assert_eq!(completed["run_id"], run_id);
    assert_eq!(completed["generation"], 1);
    let assignment_counts: usize = completed["assignments"].as_array().unwrap().len();
    assert_eq!(assignment_counts, 1);

    let (status, run) = http_json("GET", &studio.base, &format!("/api/v1/runs/{run_id}"), None);
    assert_eq!(status, 200, "{run}");
    assert_eq!(run["result"]["state"], "Completed");
    assert_eq!(run["result"]["result"]["records"][0]["clean_name"], "Ada");

    // Preview has no target-write path: the only installed plugin is a
    // transform, the catalog revision is unchanged, and no other job exists.
    let (status, after) = http_json("GET", &studio.base, "/api/v1/plugins", None);
    assert_eq!(status, 200);
    assert_eq!(after["result"]["revision"], revision_before);
    assert_eq!(after["result"]["items"].as_array().unwrap().len(), 1);
    assert_eq!(
        flowra(&dir, &["resources", "list", "job", "--json"], None).1["result"]["items"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    worker.stop("shutdown");
    c.stop("shutdown");
    drop(studio);
}
