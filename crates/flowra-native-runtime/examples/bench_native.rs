//! Host-only regression measurement. No database or CDC delivery claims.
use flowra_native_runtime::{NativeLimits, NativeSession};
use serde_json::json;
use std::time::{Duration, Instant};

async fn sample(
    phase: &str,
    round: usize,
    session: &mut NativeSession,
    batches: usize,
    rows: usize,
) {
    let pid = session.pid().unwrap();
    let baseline = session.cpu_micros().expect("CPU counters required");
    let start = Instant::now();
    let mut latency = Vec::with_capacity(batches);
    for _ in 0..batches {
        let tick = Instant::now();
        let page = session
            .call("read", json!({"rows":rows}), json!({"limit":rows}))
            .await
            .unwrap();
        latency.push(tick.elapsed().as_micros());
        let data = page["records"].as_array().unwrap();
        assert_eq!(data.len(), rows);
        assert_eq!(page["done"], true);
        for (i, row) in data.iter().enumerate() {
            assert_eq!(row["id"], i);
            assert_eq!(row["name"], format!("row-{i}"));
            assert_eq!(row["pid"], pid);
            assert_eq!(row["residentCalls"], session.calls());
        }
    }
    let duration = start.elapsed();
    let cpu = session.cpu_micros().unwrap() - baseline;
    latency.sort_unstable();
    let percentile = |p: usize| latency[(p * batches).div_ceil(100) - 1];
    println!(
        "{}",
        json!({"phase":phase,"round":round,"batches":batches,"rowsPerBatch":rows,
        "elapsedUs":duration.as_micros(),"rowsPerSecond":((rows*batches) as f64/duration.as_secs_f64()) as u64,
        "p50Us":percentile(50),"p95Us":percentile(95),"p99Us":percentile(99),
        "childCpuUs":cpu,"childPeakMemoryBytes":session.peak_memory_bytes().unwrap(),
        "sessionPeakFrameBytes":session.peak_frame_bytes(),"maxOutstandingRequests":1,
        "isolation":session.isolation_kind().as_str(),"verifiedRows":rows*batches})
    );
}

fn main() {
    let bin = std::env::current_exe()
        .unwrap()
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join(format!(
            "flowra-native-source{}",
            std::env::consts::EXE_SUFFIX
        ));
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let mut host = NativeSession::spawn(
                &bin,
                NativeLimits::new(1000, 256, Duration::from_secs(10)).unwrap(),
            )
            .await
            .unwrap();
            sample("warmup", 0, &mut host, 128, 64).await;
            for round in 1..=3 {
                sample("steady", round, &mut host, 1024, 64).await;
            }
            sample("saturated", 0, &mut host, 256, 1024).await;
            host.shutdown().await;
        });
}
