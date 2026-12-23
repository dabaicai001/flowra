//! Test helper: own one native session until killed by the test.
use flowra_native_runtime::{NativeLimits, NativeSession};
use serde_json::json;
use std::io::Write;
use std::path::PathBuf;
use std::time::Duration;

fn main() {
    let mut args = std::env::args().skip(1);
    let binary = PathBuf::from(args.next().expect("plugin binary"));
    let pid_file = PathBuf::from(args.next().expect("descendant pid file"));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async move {
        let mut session = NativeSession::spawn(
            &binary,
            NativeLimits::new(250, 128, Duration::from_secs(20)).unwrap(),
        )
        .await
        .unwrap();
        let result = session
            .call(
                "read",
                json!({"rows": 1, "behavior": "tree", "pidPath": pid_file}),
                json!({"limit": 1}),
            )
            .await
            .unwrap();
        assert_eq!(result["done"], true);
        println!("READY {}", session.pid().unwrap());
        std::io::stdout().flush().unwrap();
        tokio::time::sleep(Duration::from_secs(60)).await;
        session.shutdown().await;
    });
}
