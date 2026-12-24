//! Independent readback after the native plugin benchmark, outside its timers.
use flowra_mysql_source::{Connector, load_profile};
use serde_json::json;

#[tokio::test]
#[ignore = "requires the disposable services and handle list from scripts/bench_p04.py"]
async fn verify_all_benchmark_handles() {
    let handles: Vec<(String, String)> = serde_json::from_str(
        &std::env::var("FLOWRA_P04_HANDLES").expect("missing measured handles"),
    )
    .unwrap();
    let source = Connector::open(load_profile("flowra").unwrap())
        .await
        .unwrap();
    let mut maxima = [0; 2];
    for (kind, id) in &handles {
        let handle = source.store().get_handle(id).await.unwrap();
        assert_eq!(handle.table, "bench");
        match kind.as_str() {
            "snapshot" => {
                for chunk in handle.shards.iter().flat_map(|s| &s.chunks) {
                    maxima[0] = maxima[0].max(chunk.bytes);
                }
                let rows = source.snapshot_rows(&handle).await.unwrap();
                assert_eq!(rows.len(), 50_000);
                for (i, row) in rows.iter().enumerate() {
                    assert_eq!(
                        row,
                        json!({"id": i, "note": "x".repeat(64)})
                            .as_object()
                            .unwrap()
                    );
                }
            }
            "cdc" => {
                for chunk in &handle.change_chunks {
                    maxima[1] = maxima[1].max(chunk.bytes);
                }
                let changes = source.change_rows(&handle).await.unwrap();
                assert_eq!(changes.len(), 50_000);
                for (i, change) in changes.into_iter().enumerate() {
                    assert_eq!(change.tx, (i / 10_000) as u64);
                    assert_eq!(change.seq, (i % 10_000) as u64);
                    assert!(change.before.is_none());
                    assert_eq!(change.primary_key, i);
                    assert_eq!(
                        change.after.as_ref(),
                        json!({"id": i, "note": "x".repeat(64)}).as_object()
                    );
                }
            }
            _ => panic!("unknown workload"),
        }
    }
    assert!(maxima.iter().all(|size| *size > 0));
    println!("verified={} max_chunk_bytes={maxima:?}", handles.len());
}
