use super::*;
use tokio::io::duplex;

fn allocation() -> Allocation {
    Allocation {
        run_id: "1234567890abcdef1234567890abcdef".into(),
        generation: 5,
        unit: 0,
    }
}

fn run(test: impl Future<Output = ()>) {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap()
        .block_on(test)
}

#[test]
fn credit_bounds_generation_and_rejects_replays() {
    run(async {
        let (tx, lease) = watch::channel(Instant::now() + Duration::from_secs(10));
        let (mut client, mut server) = duplex(4096);
        let stats = Metrics::default();
        let flow = Flow::new(stats.clone(), lease);
        let sender = tokio::spawn(async move { flow.send(&mut client, &allocation(), 1).await });
        let mut preface = [0; 32];
        read(&mut server, &mut preface).await.unwrap();
        write(&mut server, &preface).await.unwrap();
        write(&mut server, &credit(0, DEPTH * RECORD))
            .await
            .unwrap();
        let mut batch = [0; 4 + RECORD];
        for index in 0..DEPTH {
            read(&mut server, &mut batch).await.unwrap();
            assert_eq!(&batch[4..12], &(index as u64).to_be_bytes());
        }
        assert!(
            timeout(Duration::from_millis(40), server.read_u8())
                .await
                .is_err()
        );
        assert_eq!(stats.lock().unwrap().peak, DEPTH * RECORD);
        write(&mut server, &credit(1, RECORD)).await.unwrap();
        read(&mut server, &mut batch).await.unwrap();
        assert_eq!(&batch[4..12], &4u64.to_be_bytes());
        write(&mut server, &credit(1, RECORD)).await.unwrap();
        assert_eq!(sender.await.unwrap(), Err("data_credit"));
        assert_eq!(stats.lock().unwrap().records, 1);
        drop(tx);
    });
}

#[test]
fn malformed_frames_expired_leases_and_wrong_attempts_never_earn_credit() {
    run(async {
        for (fault, expected) in [
            ("version", "data_attempt"),
            ("run", "data_attempt"),
            ("generation", "data_attempt"),
            ("oversized", "data_length"),
            ("zero", "data_length"),
            ("unaligned", "data_length"),
            ("wrong_size", "data_length"),
            ("truncated", "data_truncated"),
            ("gap", "data_sequence"),
            ("payload", "data_sequence"),
            ("expired", "data_expired"),
        ] {
            let (tx, lease) = watch::channel(Instant::now() + Duration::from_secs(10));
            let (mut client, mut server) = duplex(4096);
            let stats = Metrics::default();
            let flow = Flow::new(stats.clone(), lease);
            let mut preface = hello(&allocation(), RECORD).unwrap();
            match fault {
                "version" => preface[3] += 1,
                "run" => preface[4] ^= 1,
                "generation" => preface[27] -= 1,
                "oversized" => preface[28..].fill(255),
                "zero" => preface[28..].fill(0),
                "unaligned" => preface[31] += 1,
                "expired" => {
                    tx.send_replace(Instant::now());
                }
                _ => {}
            }
            write(&mut client, &preface).await.unwrap();
            client
                .write_u32(if fault == "wrong_size" {
                    u32::MAX
                } else {
                    RECORD as u32
                })
                .await
                .unwrap();
            let mut row = record(u64::from(fault == "gap"));
            if fault == "payload" {
                row[63] ^= 1;
            }
            if fault != "truncated" {
                write(&mut client, &row).await.unwrap();
            }
            client.shutdown().await.unwrap();
            assert_eq!(
                flow.receive(&mut server, &allocation(), Duration::ZERO)
                    .await,
                Err(expected),
                "{fault}"
            );
            assert_eq!(stats.lock().unwrap().records, 0);
            drop(server);
            let mut replies = vec![];
            client.read_to_end(&mut replies).await.unwrap();
            assert!(replies.len() <= 44);
        }
    });
}

#[test]
fn stalled_stream_times_out_in_both_directions() {
    run(async {
        let (mut reader, _other) = duplex(1);
        let blocked = tokio::spawn(async move {
            let (mut writer, _other) = duplex(1);
            write(&mut writer, &[0, 1]).await
        });
        assert_eq!(read(&mut reader, &mut [0]).await, Err("data_timeout"));
        assert_eq!(blocked.await.unwrap(), Err("data_timeout"));
    });
}
