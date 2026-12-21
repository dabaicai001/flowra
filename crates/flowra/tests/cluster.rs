use std::{
    io::{BufRead, BufReader},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

const BIN: &str = env!("CARGO_BIN_EXE_flowra");

struct Coordinator(Child);
impl Drop for Coordinator {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn independent_workers_match_by_plugin_and_return_catalog() {
    check_dispatch(false);
}

#[test]
fn one_registration_serves_two_tasks_over_one_connection() {
    check_dispatch(true);
}

fn check_dispatch(batch: bool) {
    let mut command = Command::new(BIN);
    command.args(["coordinator", "127.0.0.1:0", "org.example.mask@0.1.0"]);
    if batch {
        command.arg("org.example.mysql@0.1.0");
    }
    let mut server = Coordinator(
        command
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let mut logs = BufReader::new(server.0.stderr.take().unwrap());
    let mut line = String::new();
    logs.read_line(&mut line).unwrap();
    let addr = line.trim().strip_prefix("listening ").unwrap();

    let mut jobs = vec![
        ("a", "mysql", "no matching task"),
        ("b", "mask", "completed org.example.mask@0.1.0"),
    ];
    if batch {
        jobs = vec![(
            "b",
            "mask",
            "completed org.example.mask@0.1.0\ncompleted org.example.mysql@0.1.0",
        )];
    }
    for (id, path, expected) in jobs {
        let mut worker = Command::new(BIN);
        worker.args([
            "worker",
            addr,
            id,
            &format!("../../examples/plugins/{path}"),
        ]);
        if batch {
            worker.arg("../../examples/plugins/mysql");
        }
        let result = worker.output().unwrap();
        assert!(result.status.success(), "{:?}", result.stderr);
        assert_eq!(String::from_utf8(result.stdout).unwrap().trim(), expected);
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    while server.0.try_wait().unwrap().is_none() {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(server.0.wait().unwrap().success());
    let results: Vec<serde_json::Value> =
        serde_json::Deserializer::from_reader(server.0.stdout.take().unwrap())
            .into_iter()
            .collect::<Result<_, _>>()
            .unwrap();
    assert_eq!(results.len(), if batch { 2 } else { 1 });
    if batch {
        assert_eq!(results[1]["entry"]["placement"], "connections");
    }
    let result = &results[0];
    assert_eq!(result["worker"], "b");
    assert_eq!(result["entry"]["placement"], "operators");
}

#[test]
fn worker_rejects_duplicate_plugins_before_connecting() {
    let path = "../../examples/plugins/mask";
    let result = Command::new(BIN)
        .args(["worker", "127.0.0.1:0", "a", path, path])
        .output()
        .unwrap();
    assert!(!result.status.success());
    assert!(
        String::from_utf8(result.stderr)
            .unwrap()
            .contains("duplicate plugin")
    );
}
