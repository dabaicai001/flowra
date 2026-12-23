use flowra_native_runtime::{NativeLimits, NativeSession};
use serde_json::{Value, json};
use std::path::PathBuf;
use std::time::{Duration, Instant};

fn cargo_artifact(package: &str, kind: &str, name: &str) -> PathBuf {
    let output = std::process::Command::new("cargo")
        .args([
            "build",
            "--locked",
            "--quiet",
            "--message-format=json-render-diagnostics",
            "-p",
            package,
            kind,
            name,
        ])
        .stderr(std::process::Stdio::inherit())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "cannot build native fixture {name}"
    );
    for line in String::from_utf8_lossy(&output.stdout).lines() {
        let Ok(message) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        if message["reason"] == "compiler-artifact"
            && message["target"]["name"] == name
            && let Some(path) = message["executable"].as_str()
        {
            return PathBuf::from(path);
        }
    }
    panic!("cargo did not report an executable for {name}");
}

fn binary(name: &str) -> PathBuf {
    let package = if name == "flowra-native-source" {
        "flowra-example-native-source"
    } else {
        "flowra-example-native-sink"
    };
    cargo_artifact(package, "--bin", name)
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

fn limits(cpu_millis: u32, memory_mib: u64, timeout: Duration) -> NativeLimits {
    NativeLimits::new(cpu_millis, memory_mib, timeout).unwrap()
}

fn source_limits() -> NativeLimits {
    limits(1000, 256, Duration::from_secs(5))
}

#[test]
fn resident_session_reuses_process_and_state() {
    runtime().block_on(async {
        let mut session = NativeSession::spawn(&binary("flowra-native-source"), source_limits())
            .await
            .unwrap();
        let pid = session.pid().unwrap();
        #[cfg(windows)]
        assert_eq!(session.isolation_kind().as_str(), "windows-job-object");
        assert!(session.is_alive());

        let discover = session
            .call("discover", json!({"rows": 2}), json!({}))
            .await
            .unwrap();
        assert_eq!(discover["schema"][0]["name"], "id");
        let first = session
            .call(
                "read",
                json!({"rows": 4, "prefix": "batch"}),
                json!({"offset": 0, "limit": 3}),
            )
            .await
            .unwrap();
        assert_eq!(first["records"].as_array().unwrap().len(), 3);
        assert_eq!(first["records"][0]["name"], "batch-0");
        assert_eq!(first["records"][0]["residentCalls"], 2);
        let second = session
            .call(
                "read",
                json!({"rows": 4, "prefix": "batch"}),
                json!({"offset": 3, "limit": 3}),
            )
            .await
            .unwrap();
        assert_eq!(second["records"].as_array().unwrap().len(), 1);
        assert_eq!(second["records"][0]["residentCalls"], 3);
        assert_eq!(session.pid(), Some(pid));
        assert_eq!(session.calls(), 3);
        let peak = session.peak_memory_bytes().unwrap_or(0);
        assert!(peak > 0, "expected non-zero peak memory accounting");
        assert!(
            session.isolation_kind().as_str().contains("job-object")
                || session.isolation_kind().as_str().contains("cgroup")
        );
        session.shutdown().await;
    });
}

#[test]
fn resident_sink_reuses_sequence_counter_and_contract_envelope() {
    runtime().block_on(async {
        let mut session = NativeSession::spawn(&binary("flowra-native-sink"), source_limits())
            .await
            .unwrap();
        let test = session
            .call("test", json!({"schema_policy": "block"}), json!({}))
            .await
            .unwrap();
        assert_eq!(test["sink"]["connected"], true);
        assert_eq!(test["sink"]["output"]["level"], "at_least_once");
        let inspect = session
            .call(
                "inspect",
                json!({"schema_policy": "block"}),
                json!({"batch": "a".repeat(32)}),
            )
            .await
            .unwrap();
        assert_eq!(inspect["sink"]["schemaStatus"], "match");
        let handle = "b".repeat(32);
        let first = session
            .call(
                "apply",
                json!({"schema_policy": "block"}),
                json!({"batch": handle}),
            )
            .await
            .unwrap();
        let second = session
            .call(
                "apply",
                json!({"schema_policy": "block"}),
                json!({"batch": handle}),
            )
            .await
            .unwrap();
        assert_eq!(first["sink"]["seq"], 1);
        assert_eq!(second["sink"]["seq"], 2);
        assert_eq!(second["residentCalls"], 4);
        session.shutdown().await;
    });
}

#[test]
fn hung_plugin_is_killed_after_timeout_and_session_cannot_be_reused() {
    runtime().block_on(async {
        let mut session = NativeSession::spawn(
            &binary("flowra-native-source"),
            limits(1000, 256, Duration::from_millis(250)),
        )
        .await
        .unwrap();
        let started = Instant::now();
        let error = session
            .call("read", json!({"behavior": "hang"}), json!({"offset": 0}))
            .await
            .unwrap_err();
        assert_eq!(error.code, "native_timeout");
        assert!(started.elapsed() >= Duration::from_millis(200));
        assert!(started.elapsed() < Duration::from_secs(3));
        assert!(!session.is_alive());
        assert_eq!(
            session
                .call("read", json!({}), json!({}))
                .await
                .unwrap_err()
                .code,
            "native_process_failed"
        );
    });
}

#[test]
fn crash_and_memory_exhaustion_are_contained_by_the_session() {
    runtime().block_on(async {
        let mut crash = NativeSession::spawn(&binary("flowra-native-source"), source_limits())
            .await
            .unwrap();
        let error = crash
            .call("read", json!({"behavior": "crash"}), json!({}))
            .await
            .unwrap_err();
        assert_eq!(error.code, "native_process_failed");
        assert!(!crash.is_alive());

        let mut oom = NativeSession::spawn(
            &binary("flowra-native-source"),
            limits(1000, 96, Duration::from_secs(5)),
        )
        .await
        .unwrap();
        let error = oom
            .call(
                "read",
                json!({"behavior": "oom", "bytes": 256 * 1024 * 1024_u64}),
                json!({}),
            )
            .await
            .unwrap_err();
        assert_eq!(error.code, "native_process_failed", "{error:?}");
        assert!(!oom.is_alive());
        let peak = oom.peak_memory_bytes().unwrap_or(0);
        assert!(peak > 0);
        assert!(
            peak <= 96 * 1024 * 1024,
            "job exceeded its memory quota: {peak} bytes"
        );

        // The host is healthy and can start a fresh isolated session.
        let mut healthy = NativeSession::spawn(&binary("flowra-native-source"), source_limits())
            .await
            .unwrap();
        let result = healthy
            .call("read", json!({"rows": 1}), json!({"offset": 0}))
            .await
            .unwrap();
        assert_eq!(result["records"][0]["id"], 0);
        healthy.shutdown().await;
    });
}

#[test]
fn cpu_hard_cap_throttles_a_busy_plugin() {
    runtime().block_on(async {
        let mut baseline = NativeSession::spawn(
            &binary("flowra-native-source"),
            limits(1000, 256, Duration::from_secs(10)),
        )
        .await
        .unwrap();
        let started = Instant::now();
        let result = baseline
            .call(
                "read",
                json!({"behavior": "burn", "delay_ms": 400_u64}),
                json!({}),
            )
            .await
            .unwrap();
        assert_eq!(result["done"], true);
        let full_speed = started.elapsed();
        baseline.shutdown().await;

        let mut limited = NativeSession::spawn(
            &binary("flowra-native-source"),
            limits(250, 256, Duration::from_secs(10)),
        )
        .await
        .unwrap();
        assert!(limited.isolation_kind().enforces_cpu_rate());
        let initial = limited.cpu_micros().unwrap();
        let started = Instant::now();
        let mut batches = 0;
        while started.elapsed() < Duration::from_secs(2) || batches < 3 {
            let result = limited
                .call(
                    "read",
                    json!({"behavior":"burn","delay_ms":400_u64}),
                    json!({}),
                )
                .await
                .unwrap();
            assert_eq!(result["done"], true);
            batches += 1;
        }
        let elapsed = started.elapsed();
        let cpu = limited.cpu_micros().unwrap() - initial;
        assert!(cpu > 0);
        // Allow a boundary period and the OS accounting granularity.
        assert!(
            u128::from(cpu) <= elapsed.as_micros() / 4 + 50_000,
            "{cpu} CPU us in {elapsed:?}"
        );
        let capped = elapsed / batches;
        assert!(
            capped >= full_speed.mul_f64(1.5),
            "1000m={full_speed:?}, 250m={capped:?}"
        );
        limited.shutdown().await;
    });
}

#[test]
fn oversized_request_and_response_are_bounded() {
    runtime().block_on(async {
        let mut session = NativeSession::spawn(&binary("flowra-native-source"), source_limits())
            .await
            .unwrap();
        let huge_input = json!({"padding": "x".repeat(5 * 1024 * 1024)});
        let error = session
            .call("read", json!({}), huge_input)
            .await
            .unwrap_err();
        assert_eq!(error.code, "request_too_large");
        assert!(session.is_alive());
        let error = session
            .call(
                "read",
                json!({"behavior": "huge", "bytes": 5 * 1024 * 1024_u64}),
                json!({}),
            )
            .await
            .unwrap_err();
        assert_eq!(error.code, "response_too_large");
        // Error response frames leave the resident process usable.
        let result = session
            .call("read", json!({"rows": 1}), json!({"offset": 0}))
            .await
            .unwrap();
        assert_eq!(result["records"][0]["id"], Value::from(0));
        session.shutdown().await;
    });
}

#[test]
fn unsupported_disk_limit_cannot_run_unrestricted() {
    let mut limits = source_limits();
    limits.disk = Some(flowra_native_runtime::DiskLimit {
        major: u32::MAX,
        minor: u32::MAX,
        bytes_per_second: 1024,
    });
    assert!(limits.check_isolation().is_err());
}

#[test]
fn cancelled_call_cannot_mix_responses_with_the_next_batch() {
    runtime().block_on(async {
        let mut session = NativeSession::spawn(&binary("flowra-native-source"), source_limits())
            .await
            .unwrap();
        let interrupted = tokio::time::timeout(
            Duration::from_millis(100),
            session.call("read", json!({"behavior":"hang"}), json!({})),
        )
        .await;
        assert!(interrupted.is_err());
        let err = session
            .call("read", json!({"rows":1}), json!({}))
            .await
            .unwrap_err();
        assert_eq!(err.code, "native_interrupted");
        assert!(!session.is_alive());
    });
}

/// A neighbor under heavy CPU and memory pressure must not corrupt or kill
/// another allocation. The latency ceiling is intentionally generous so it
/// detects loss of isolation, not ordinary scheduler noise.
async fn neighbor_read(session: &mut NativeSession) -> Value {
    let result = session
        .call(
            "read",
            json!({"rows": 4, "prefix": "neighbor"}),
            json!({"limit": 2}),
        )
        .await
        .unwrap();
    assert_eq!(result["records"].as_array().unwrap().len(), 2);
    result
}

#[test]
fn resident_neighbor_survives_cpu_saturation_memory_exhaustion_and_crash() {
    runtime().block_on(async {
        let mut healthy = NativeSession::spawn(
            &binary("flowra-native-source"),
            limits(500, 256, Duration::from_secs(5)),
        )
        .await
        .unwrap();
        let healthy_pid = healthy.pid().unwrap();
        let idle_start = Instant::now();
        for _ in 0..10 {
            neighbor_read(&mut healthy).await;
        }
        let idle = idle_start.elapsed();

        let mut noisy_cpu = NativeSession::spawn(
            &binary("flowra-native-source"),
            limits(250, 128, Duration::from_secs(15)),
        )
        .await
        .unwrap();
        let noisy_cpu = tokio::spawn(async move {
            let start = Instant::now();
            let result = noisy_cpu
                .call(
                    "read",
                    json!({"rows": 1, "behavior": "burn", "delay_ms": 1200_u64}),
                    json!({}),
                )
                .await;
            let duration = start.elapsed();
            noisy_cpu.shutdown().await;
            (result, duration)
        });
        let pressure_start = Instant::now();
        let mut worst = Duration::ZERO;
        for _ in 0..20 {
            let tick = Instant::now();
            neighbor_read(&mut healthy).await;
            worst = worst.max(tick.elapsed());
        }
        let pressure = pressure_start.elapsed();
        let (noisy_result, _noisy_duration) = noisy_cpu.await.unwrap();
        assert!(noisy_result.is_ok());
        assert_eq!(healthy.pid(), Some(healthy_pid));
        assert!(
            pressure < Duration::from_secs(5),
            "neighbor stalled: {pressure:?} (idle sample {idle:?})"
        );
        assert!(
            worst < Duration::from_secs(1),
            "neighbor request took {worst:?} under CPU pressure (idle sample {idle:?})"
        );
        // The noisy allocation may overshoot its 250m share only by kernel
        // accounting granularity over the whole run (same assertion as the
        // dedicated CPU cap test).
        let cpu = {
            let mut noisy = NativeSession::spawn(
                &binary("flowra-native-source"),
                limits(250, 128, Duration::from_secs(10)),
            )
            .await
            .unwrap();
            let baseline = noisy.cpu_micros().unwrap();
            let started = Instant::now();
            noisy
                .call(
                    "read",
                    json!({"rows": 1, "behavior": "burn", "delay_ms": 1200_u64}),
                    json!({}),
                )
                .await
                .unwrap();
            let elapsed = started.elapsed();
            let used = noisy.cpu_micros().unwrap() - baseline;
            noisy.shutdown().await;
            assert!(
                u128::from(used) <= elapsed.as_micros() / 4 + 100_000,
                "noisy CPU {used}us over {elapsed:?} exceeded 250m share"
            );
            used
        };
        assert!(cpu > 0);

        // A sibling that hits its memory ceiling dies; the healthy session
        // keeps its PID, resident state and ability to serve batches.
        let mut oom = NativeSession::spawn(
            &binary("flowra-native-source"),
            limits(1000, 96, Duration::from_secs(5)),
        )
        .await
        .unwrap();
        let error = oom
            .call(
                "read",
                json!({"behavior": "oom", "bytes": 256 * 1024 * 1024_u64}),
                json!({}),
            )
            .await
            .unwrap_err();
        assert_eq!(error.code, "native_process_failed");
        assert!(!oom.is_alive());
        assert!(oom.peak_memory_bytes().unwrap_or(0) <= 96 * 1024 * 1024);

        let mut crash = NativeSession::spawn(&binary("flowra-native-source"), source_limits())
            .await
            .unwrap();
        let error = crash
            .call("read", json!({"behavior": "crash"}), json!({}))
            .await
            .unwrap_err();
        assert_eq!(error.code, "native_process_failed");
        let after = neighbor_read(&mut healthy).await;
        assert_eq!(after["records"][0]["name"], "neighbor-0");
        assert_eq!(healthy.pid(), Some(healthy_pid));
        healthy.shutdown().await;
    });
}

#[cfg(target_os = "linux")]
fn process_is_running(pid: u32) -> bool {
    let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) else {
        return false;
    };
    let state = stat
        .rsplit_once(')')
        .and_then(|(_, rest)| rest.trim_start().chars().next());
    !matches!(state, None | Some('Z' | 'X'))
}

#[cfg(windows)]
fn process_is_running(pid: u32) -> bool {
    use windows_sys::Win32::Foundation::CloseHandle;
    use windows_sys::Win32::System::Threading::{
        GetExitCodeProcess, OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION,
    };
    // SAFETY: OpenProcess returns an owned handle or null. GetExitCodeProcess
    // writes one u32 into the initialized local; CloseHandle releases it once.
    unsafe {
        let handle = OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid);
        if handle.is_null() {
            return false;
        }
        let mut code = 0_u32;
        let ok = GetExitCodeProcess(handle, &mut code);
        CloseHandle(handle);
        ok != 0 && code == 259
    }
}

fn wait_until(mut condition: impl FnMut() -> bool, timeout: Duration) -> bool {
    let started = Instant::now();
    while started.elapsed() < timeout {
        if condition() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    condition()
}

#[test]
fn cancelling_a_session_cleans_up_the_whole_resident_process_tree() {
    let tmp = tempfile::tempdir().unwrap();
    let pid_file = tmp.path().join("child.pid");
    runtime().block_on(async {
        let mut session = NativeSession::spawn(
            &binary("flowra-native-source"),
            limits(500, 256, Duration::from_secs(10)),
        )
        .await
        .unwrap();
        let plugin_pid = session.pid().unwrap();
        let result = session
            .call(
                "read",
                json!({"rows": 1, "behavior": "tree", "pidPath": pid_file}),
                json!({"limit": 1}),
            )
            .await
            .unwrap();
        assert_eq!(result["done"], true);
        let child_pid: u32 = std::fs::read_to_string(&pid_file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert!(process_is_running(plugin_pid));
        assert!(process_is_running(child_pid), "spawned child {child_pid}");
        session.shutdown().await;
    });
    let child_pid: u32 = std::fs::read_to_string(&pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(
        wait_until(|| !process_is_running(child_pid), Duration::from_secs(5)),
        "descendant {child_pid} survived session cancellation"
    );
}

#[cfg(target_os = "linux")]
fn build_example(package: &str, example: &str) -> PathBuf {
    cargo_artifact(package, "--example", example)
}

#[cfg(target_os = "linux")]
#[test]
fn worker_sigkill_leaves_no_running_descendants_or_cgroup() {
    use std::io::{BufRead, BufReader};
    use std::process::Stdio;

    let hold = build_example("flowra-native-runtime", "hold_session");
    let tmp = tempfile::tempdir().unwrap();
    let pid_file = tmp.path().join("descendant.pid");
    let mut holder = std::process::Command::new(&hold)
        .arg(binary("flowra-native-source"))
        .arg(&pid_file)
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    let holder_pid = holder.id();
    let mut output = BufReader::new(holder.stdout.take().unwrap());
    let mut ready = String::new();
    output.read_line(&mut ready).unwrap();
    assert!(
        ready.starts_with("READY "),
        "session holder did not start: {ready:?}"
    );
    let plugin_pid: u32 = ready.trim_start_matches("READY ").trim().parse().unwrap();
    let child_pid: u32 = std::fs::read_to_string(&pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(process_is_running(plugin_pid));
    assert!(process_is_running(child_pid));
    let cgroup_root = std::env::var_os("FLOWRA_CGROUP_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/sys/fs/cgroup"));
    let prefix = format!("flowra-{holder_pid}-");
    let groups = || {
        std::fs::read_dir(&cgroup_root)
            .unwrap()
            .filter_map(Result::ok)
            .filter(|entry| {
                entry
                    .file_name()
                    .to_str()
                    .is_some_and(|name| name.starts_with(&prefix))
            })
            .count()
    };
    assert_eq!(groups(), 1, "expected one cgroup for holder {holder_pid}");
    // Simulate an abrupt Worker death, not a graceful NativeSession drop.
    // SAFETY: holder is our unreaped child and SIGKILL has no pointer args.
    unsafe {
        libc::kill(holder_pid as i32, libc::SIGKILL);
    }
    holder.wait().unwrap();
    assert!(
        wait_until(
            || {
                !process_is_running(plugin_pid) && !process_is_running(child_pid) && groups() == 0
            },
            Duration::from_secs(10)
        ),
        "after Worker SIGKILL: plugin alive={}, descendant alive={}, cgroups={}",
        process_is_running(plugin_pid),
        process_is_running(child_pid),
        groups()
    );
    assert!(plugin_pid > 0 && holder_pid > 0);
}

#[cfg(target_os = "linux")]
fn whole_block_device(major: u32, minor: u32) -> Option<(u32, u32)> {
    // Linux accepts io.max only for a whole block device, never a partition.
    // A test directory's st_dev names the filesystem partition; resolve its
    // sysfs ancestor with a `dev` attribute and no `partition` marker.
    let mut node = std::fs::canonicalize(format!("/sys/dev/block/{major}:{minor}")).ok()?;
    loop {
        if !node.join("partition").exists()
            && let Ok(device) = std::fs::read_to_string(node.join("dev"))
            && let Some((major, minor)) = device.trim().split_once(':')
            && let (Ok(major), Ok(minor)) = (major.parse(), minor.parse())
        {
            return Some((major, minor));
        }
        node = node.parent()?.to_path_buf();
    }
}

#[cfg(target_os = "linux")]
#[test]
fn linux_cgroup_v2_throttles_disk_writes_and_rejects_unknown_device() {
    use std::os::unix::fs::MetadataExt;

    let directory = std::env::var_os("FLOWRA_IO_TEST_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| std::env::current_dir().unwrap());
    std::fs::create_dir_all(&directory).unwrap();
    let device = std::fs::metadata(&directory).unwrap().dev();
    let filesystem_major = libc::major(device) as u32;
    let filesystem_minor = libc::minor(device) as u32;
    let (major, minor) =
        whole_block_device(filesystem_major, filesystem_minor).unwrap_or_else(|| {
            panic!(
                "FLOWRA_IO_TEST_DIR must be on a real block device, got filesystem \
                 {filesystem_major}:{filesystem_minor} without a whole-disk ancestor"
            )
        });
    assert!(
        major > 0,
        "FLOWRA_IO_TEST_DIR must be on a real block device, got {major}:{minor}"
    );
    let target = directory.join(format!(
        "flowra-io-test-{}-{}.bin",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let bytes = 8 * 1024 * 1024_u64;
    let rate = 2 * 1024 * 1024_u64;
    let run = |target: PathBuf| {
        runtime().block_on(async move {
            // Use a fresh file for the limited allocation. Linux writeback
            // accounting is associated with the cgroup that dirtied the
            // page, so truncating and rewriting a file first dirtied by an
            // earlier (unlimited) allocation is not an isolated measurement.
            let limited_target = target.with_extension("limited.bin");
            let mut baseline =
                NativeSession::spawn(&binary("flowra-native-source"), source_limits())
                    .await
                    .unwrap();
            let started = Instant::now();
            let result = baseline
                .call(
                    "read",
                    json!({"rows": 1, "behavior": "write", "path": target, "bytes": bytes}),
                    json!({"limit": 1}),
                )
                .await
                .unwrap();
            let unrestricted = started.elapsed();
            assert_eq!(result["done"], true);
            baseline.shutdown().await;
            assert_eq!(std::fs::metadata(&target).unwrap().len(), bytes);
            let _ = std::fs::remove_file(&target);

            let mut limited = source_limits();
            limited.timeout = Duration::from_secs(20);
            limited.disk = Some(flowra_native_runtime::DiskLimit {
                major,
                minor,
                bytes_per_second: rate,
            });
            let mut session = NativeSession::spawn(&binary("flowra-native-source"), limited)
                .await
                .unwrap();
            assert_eq!(session.isolation_kind().as_str(), "linux-cgroup-v2");
            let started = Instant::now();
            let result = session
                .call(
                    "read",
                    json!({
                        "rows": 1,
                        "behavior": "write",
                        "path": limited_target,
                        "bytes": bytes
                    }),
                    json!({"limit": 1}),
                )
                .await
                .unwrap();
            let throttled = started.elapsed();
            assert_eq!(result["done"], true);
            session.shutdown().await;
            assert_eq!(std::fs::metadata(&limited_target).unwrap().len(), bytes);
            let _ = std::fs::remove_file(&limited_target);
            (unrestricted, throttled)
        })
    };
    let first = run(target.clone());
    let second = run(target.clone());
    for (unrestricted, throttled) in [first, second] {
        // Frozen before the run: 8 MiB at 2 MiB/s needs at least 3 seconds
        // (75% of the ideal 4s, allowing ramp/accounting variance), and must
        // be strictly slower than the unrestricted write to the same device.
        assert!(
            throttled >= Duration::from_secs(3),
            "8 MiB write was not throttled: {throttled:?} (unrestricted {unrestricted:?})"
        );
        assert!(
            throttled > unrestricted.mul_f64(1.5),
            "throttled {throttled:?} vs unrestricted {unrestricted:?}"
        );
    }
    let mut unsupported = source_limits();
    unsupported.disk = Some(flowra_native_runtime::DiskLimit {
        major: u32::MAX,
        minor: u32::MAX,
        bytes_per_second: 1024,
    });
    let error = runtime()
        .block_on(NativeSession::spawn(
            &binary("flowra-native-source"),
            unsupported,
        ))
        .err()
        .expect("unknown io device must not run unrestricted");
    assert!(
        matches!(
            error.code.as_str(),
            "isolation_unavailable" | "isolation_configure_failed"
        ),
        "{error:?}"
    );
}
