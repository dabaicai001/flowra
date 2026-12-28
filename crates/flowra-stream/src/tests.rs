use super::*;

fn plan(window: Window) -> Plan {
    Plan {
        key: "id".into(),
        group: "region".into(),
        value: "amount".into(),
        time: "ts".into(),
        window,
        size: 10,
        step: 5,
        lateness: 2,
        partitions: 1,
    }
}
fn row(id: i64, region: &str, amount: i64, ts: i64) -> Value {
    json!({"id":id,"region":region,"amount":amount,"ts":ts})
}
fn wm(ts: i64) -> Value {
    json!({"op":"watermark","ts":ts})
}

#[test]
fn retracts_price_move_and_delete_including_zero_and_atomic_error() {
    let mut e = Engine::new(plan(Window::Changes)).unwrap();
    let a = row(1, "east", 100, 1);
    let b = row(1, "east", 80, 2);
    let c = row(1, "south", 80, 3);
    let tx = [
        json!({"after":a}),
        json!({"before":a,"after":b}),
        json!({"before":b,"after":c}),
        json!({"before":c}),
    ];
    assert_eq!(
        e.apply(&tx).unwrap(),
        json!([
            {"before":null,"after":{"region":"east","sum":100}},
            {"before":{"region":"east","sum":100},"after":{"region":"east","sum":80}},
            {"before":{"region":"east","sum":80},"after":null},
            {"before":null,"after":{"region":"south","sum":80}},
            {"before":{"region":"south","sum":80},"after":null}
        ])
        .as_array()
        .unwrap()
        .clone()
    );
    let snapshot = e.snapshot();
    assert_eq!(
        e.apply(&[tx[0].clone(), tx[0].clone()]),
        Err((1, "duplicate_key"))
    );
    assert_eq!(snapshot, e.snapshot());
    assert_eq!(
        e.apply(&[json!({"after":row(1,"x",0,0)})]).unwrap()[0]["after"]["sum"],
        0
    );
}

#[test]
fn partition_min_idle_resume_final_and_restore() {
    let mut p = plan(Window::Tumbling);
    p.partitions = 2;
    let mut e = Engine::new(p.clone()).unwrap();
    let first = json!({"partition":0,"after":row(1,"x",2,9)});
    let second = json!({"partition":1,"after":row(2,"x",4,2)});
    assert!(
        e.apply(&[
            first,
            json!({"op":"watermark","partition":0,"ts":12}),
            second
        ])
        .unwrap()
        .is_empty()
    );
    let (bytes, hash) = e.snapshot();
    let mut resumed = Engine::restore(&p, &bytes, hash).unwrap();
    let rest = [
        json!({"op":"idle","partition":1}),
        json!({"op":"watermark","partition":1,"ts":5}),
        json!({"partition":1,"before":row(2,"x",4,2),"after":row(2,"y",3,12)}),
        json!({"partition":1,"after":row(3,"y",9,10)}),
        json!({"op":"end","partition":1}),
        json!({"op":"end","partition":0}),
    ];
    let out = resumed.apply(&rest).unwrap();
    assert_eq!(out, e.apply(&rest).unwrap());
    assert_eq!(e.snapshot(), resumed.snapshot());
    assert_eq!(out.len(), 3);
    assert_eq!(
        out[0],
        json!({"region":"x","windowStart":0,"windowEnd":10,"sum":6})
    );
    assert_eq!(out[1], json!({"op":"late","watermark":12,"change":rest[2]}));
    assert_eq!(
        out[2],
        json!({"region":"y","windowStart":10,"windowEnd":20,"sum":9})
    );
    assert!(resumed.rows.is_empty());
    assert_eq!(e.apply(&rest), Err((0, "partition_ended")));
    p.size += 1;
    assert!(Engine::restore(&p, &bytes, hash).is_err());
    assert!(Engine::restore(&p, &bytes, [0; 32]).is_err());
}

#[test]
fn sliding_negative_time_emits_once_and_handles_partial_lateness() {
    let mut e = Engine::new(plan(Window::Sliding)).unwrap();
    let r = row(1, "x", 7, -1);
    let out = e
        .apply(&[json!({"after":r}), wm(2), wm(2), json!({"before":r}), wm(7)])
        .unwrap();
    assert_eq!(out.len(), 3);
    assert_eq!(out[0]["windowStart"], -10);
    assert_eq!(out[1]["op"], "late");
    assert_eq!(out[2]["windowStart"], -5);
    assert_eq!(out[2]["sum"], 7);
    assert_eq!(e.apply(&[wm(6)]), Err((0, "watermark_regression")));
}

#[test]
fn session_split_on_bridge_delete_and_checked_math() {
    let mut e = Engine::new(plan(Window::Session)).unwrap();
    let bridge = row(2, "a", 8, 9);
    let out = e
        .apply(&[
            json!({"after":row(1,"a",1,0)}),
            json!({"after":row(3,"a",2,18)}),
            json!({"after":bridge}),
            json!({"before":bridge}),
            wm(30),
        ])
        .unwrap();
    assert_eq!(out.len(), 2);
    assert_eq!(out[0]["sum"], 1);
    assert_eq!(out[1]["sum"], 2);
    assert_eq!(
        e.apply(&[
            json!({"after":row(1,"x",i64::MAX,40)}),
            json!({"after":row(2,"x",1,42)}),
            wm(60)
        ]),
        Err((2, "numeric_overflow"))
    );
    assert!(e.rows.is_empty());
}

#[test]
fn late_before_and_after_images_across_windows_emit_late_and_keep_state() {
    let mut e = Engine::new(plan(Window::Tumbling)).unwrap();
    let a = row(1, "east", 100, 1);
    let b = row(2, "east", 50, 15);
    let c = row(3, "east", 7, 15);
    let first = e
        .apply(&[
            json!({"after": a}),
            json!({"after": b}),
            json!({"after": c}),
            wm(12),
        ])
        .unwrap();
    assert_eq!(
        first,
        vec![json!({"region":"east","windowStart":0,"windowEnd":10,"sum":100})]
    );
    // Moving a row from a finalized window into an open window is one expired
    // update: the open-window half must not be applied either.
    let before_late = json!({"before":a,"after":row(1,"east",100,15)});
    // The reverse direction: the before image is live, the after image is expired.
    let after_late = json!({"before":c,"after":row(3,"east",7,5)});
    let snapshot = e.snapshot();
    let out = e.apply(&[before_late.clone(), after_late.clone()]).unwrap();
    assert_eq!(
        out,
        vec![
            json!({"op":"late","watermark":12,"change":before_late}),
            json!({"op":"late","watermark":12,"change":after_late}),
        ]
    );
    assert_eq!(snapshot, e.snapshot());
    assert_eq!(
        e.apply(&[wm(22)]).unwrap(),
        vec![json!({"region":"east","windowStart":10,"windowEnd":20,"sum":57})]
    );
    assert!(e.rows.is_empty());
}

#[test]
fn sliding_update_touching_a_finalized_span_is_late_and_keeps_open_window() {
    let mut e = Engine::new(plan(Window::Sliding)).unwrap();
    let r1 = row(1, "g", 10, 6);
    let r2 = row(2, "g", 5, 7);
    let out = e
        .apply(&[json!({"after":r1}), json!({"after":r2}), wm(12)])
        .unwrap();
    assert_eq!(
        out,
        vec![json!({"region":"g","windowStart":0,"windowEnd":10,"sum":15})]
    );
    let snapshot = e.snapshot();
    let change = json!({"before":r1,"after":row(1,"g",20,6)});
    assert_eq!(
        e.apply(std::slice::from_ref(&change)).unwrap(),
        vec![json!({"op":"late","watermark":12,"change":change})]
    );
    // The overlapping [5,15) span is still open, but no partial correction lands.
    assert_eq!(snapshot, e.snapshot());
    assert_eq!(
        e.apply(&[wm(17)]).unwrap(),
        vec![json!({"region":"g","windowStart":5,"windowEnd":15,"sum":15})]
    );
    assert!(e.rows.is_empty());
}

#[test]
fn windowed_before_mismatch_and_duplicate_key_are_atomic() {
    let mut e = Engine::new(plan(Window::Tumbling)).unwrap();
    let a = row(1, "x", 10, 1);
    let b = row(2, "x", 20, 15);
    assert!(
        e.apply(&[json!({"after":a}), json!({"after":b}), wm(4)])
            .unwrap()
            .is_empty()
    );
    let snapshot = e.snapshot();
    assert_eq!(
        e.apply(&[
            json!({"after":row(3,"x",5,16)}),
            json!({"before":row(1,"x",99,1)}),
        ])
        .unwrap_err(),
        (1, "before_mismatch")
    );
    assert_eq!(snapshot, e.snapshot());
    assert_eq!(
        e.apply(&[
            json!({"after":row(3,"x",5,16)}),
            json!({"after":row(3,"x",7,17)}),
        ])
        .unwrap_err(),
        (1, "duplicate_key")
    );
    assert_eq!(snapshot, e.snapshot());
    // A move onto an existing key fails as a whole and keeps the source row.
    assert_eq!(
        e.apply(&[json!({"before":a,"after":row(2,"x",11,2)})])
            .unwrap_err(),
        (0, "duplicate_key")
    );
    assert_eq!(snapshot, e.snapshot());
    assert_eq!(e.rows.len(), 2);
}

#[test]
fn changes_before_mismatch_and_overflow_are_atomic() {
    let mut e = Engine::new(plan(Window::Changes)).unwrap();
    let a = row(1, "east", 100, 1);
    assert_eq!(
        e.apply(&[json!({"after":a})]).unwrap(),
        vec![json!({"before":null,"after":{"region":"east","sum":100}})]
    );
    let snapshot = e.snapshot();
    assert_eq!(
        e.apply(&[
            json!({"after":row(2,"east",5,1)}),
            json!({"before":row(1,"east",99,1)}),
        ])
        .unwrap_err(),
        (1, "before_mismatch")
    );
    assert_eq!(snapshot, e.snapshot());
    assert_eq!(
        e.apply(&[
            json!({"before":row(1,"east",100,1)}),
            json!({"before":row(1,"east",100,1)}),
        ])
        .unwrap_err(),
        (1, "before_mismatch")
    );
    assert_eq!(snapshot, e.snapshot());
    assert_eq!(
        e.apply(&[json!({"after":row(2,"east",i64::MAX,1)})])
            .unwrap_err(),
        (0, "numeric_overflow")
    );
    assert_eq!(snapshot, e.snapshot());
}

#[test]
fn watermark_regression_is_rejected_atomically_per_partition() {
    let mut p = plan(Window::Tumbling);
    p.partitions = 2;
    let mut e = Engine::new(p).unwrap();
    assert!(
        e.apply(&[
            json!({"partition":0,"after":row(1,"x",1,1)}),
            json!({"partition":0,"op":"watermark","ts":12}),
        ])
        .unwrap()
        .is_empty()
    );
    let snapshot = e.snapshot();
    assert_eq!(
        e.apply(&[
            json!({"partition":0,"after":row(2,"x",5,15)}),
            json!({"partition":0,"op":"watermark","ts":13}),
            json!({"partition":0,"op":"watermark","ts":12}),
        ])
        .unwrap_err(),
        (2, "watermark_regression")
    );
    assert_eq!(snapshot, e.snapshot());
    // Equal watermarks are idempotent.
    assert!(
        e.apply(&[json!({"partition":0,"op":"watermark","ts":12})])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        e.apply(&[json!({"partition":0,"op":"watermark","ts":11})])
            .unwrap_err(),
        (0, "watermark_regression")
    );
    // A partition that never reported a high may report below another partition's high;
    // the global watermark is the minimum of the active partitions.
    assert!(
        e.apply(&[json!({"partition":1,"op":"watermark","ts":5})])
            .unwrap()
            .is_empty()
    );
    assert_eq!(e.watermark, Some(5));
    assert_eq!(
        e.apply(&[json!({"partition":1,"op":"watermark","ts":4})])
            .unwrap_err(),
        (0, "watermark_regression")
    );
    assert!(
        e.apply(&[json!({"partition":1,"op":"watermark","ts":5})])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn idle_partitions_are_excluded_and_end_flushes_all_windows() {
    let mut p = plan(Window::Tumbling);
    p.partitions = 3;
    let mut e = Engine::new(p).unwrap();
    let out = e
        .apply(&[
            json!({"partition":0,"after":row(1,"x",1,1)}),
            json!({"partition":0,"op":"watermark","ts":12}),
            json!({"partition":1,"after":row(2,"y",2,2)}),
            json!({"partition":1,"op":"watermark","ts":13}),
            json!({"partition":2,"op":"watermark","ts":20}),
        ])
        .unwrap();
    assert_eq!(
        out,
        vec![
            json!({"region":"x","windowStart":0,"windowEnd":10,"sum":1}),
            json!({"region":"y","windowStart":0,"windowEnd":10,"sum":2}),
        ]
    );
    assert_eq!(e.watermark, Some(12));
    // With two partitions idle, the remaining one drives the watermark.
    assert!(
        e.apply(&[json!({"partition":0,"op":"idle"})])
            .unwrap()
            .is_empty()
    );
    assert_eq!(e.watermark, Some(13));
    assert!(
        e.apply(&[json!({"partition":1,"op":"idle"})])
            .unwrap()
            .is_empty()
    );
    assert_eq!(e.watermark, Some(20));
    // All non-ended partitions idle: the watermark stalls instead of inventing progress.
    assert!(
        e.apply(&[json!({"partition":2,"op":"idle"})])
            .unwrap()
            .is_empty()
    );
    assert_eq!(e.watermark, Some(20));
    assert!(e.rows.is_empty());
    // An idle partition resumes on ordinary input without moving the watermark backwards.
    assert!(
        e.apply(&[json!({"partition":2,"after":row(3,"z",3,15)})])
            .unwrap()
            .is_empty()
    );
    assert_eq!(e.watermark, Some(20));
    let out = e
        .apply(&[json!({"partition":2,"op":"watermark","ts":30})])
        .unwrap();
    assert_eq!(
        out,
        vec![json!({"region":"z","windowStart":10,"windowEnd":20,"sum":3})]
    );
    assert_eq!(e.watermark, Some(30));
    // Ending idle partitions cannot advance the watermark while others are idle...
    assert!(
        e.apply(&[json!({"partition":2,"op":"end"})])
            .unwrap()
            .is_empty()
    );
    assert!(
        e.apply(&[json!({"partition":1,"op":"end"})])
            .unwrap()
            .is_empty()
    );
    assert_eq!(e.watermark, Some(30));
    // ...until the last partition ends, which flushes everything.
    assert!(
        e.apply(&[json!({"partition":0,"op":"end"})])
            .unwrap()
            .is_empty()
    );
    assert_eq!(e.watermark, Some(i64::MAX));
    assert!(e.rows.is_empty());
    assert_eq!(
        e.apply(&[json!({"op":"end","partition":0})]).unwrap_err(),
        (0, "partition_ended")
    );
}

#[test]
fn session_merges_bridge_insert_and_exact_gap_splits() {
    let mut e = Engine::new(plan(Window::Session)).unwrap();
    let out = e
        .apply(&[
            json!({"after":row(1,"a",1,0)}),
            json!({"after":row(3,"a",10,18)}),
            json!({"after":row(2,"a",100,9)}),
            wm(30),
        ])
        .unwrap();
    assert_eq!(
        out,
        vec![json!({"region":"a","windowStart":0,"windowEnd":28,"sum":111})]
    );
    assert!(e.rows.is_empty());

    // A gap of exactly size does not merge, and groups never share a session.
    let mut e = Engine::new(plan(Window::Session)).unwrap();
    let out = e
        .apply(&[
            json!({"after":row(1,"a",1,0)}),
            json!({"after":row(2,"a",2,10)}),
            json!({"after":row(3,"b",3,5)}),
            wm(22),
        ])
        .unwrap();
    assert_eq!(
        out,
        vec![
            json!({"region":"a","windowStart":0,"windowEnd":10,"sum":1}),
            json!({"region":"b","windowStart":5,"windowEnd":15,"sum":3}),
            json!({"region":"a","windowStart":10,"windowEnd":20,"sum":2}),
        ]
    );
    assert!(e.rows.is_empty());
}

#[test]
fn out_of_order_cross_partition_price_changes_deletes_and_restore_match() {
    let mut p = plan(Window::Tumbling);
    p.partitions = 2;
    let mut e = Engine::new(p.clone()).unwrap();
    let a = row(1, "east", 100, 15);
    let b = row(2, "east", 50, 3);
    let c = row(3, "south", 20, 6);
    let prefix = [
        json!({"partition":0,"after":a}),
        json!({"partition":1,"after":b}),
        json!({"partition":1,"before":b,"after":row(2,"east",80,3)}),
        json!({"partition":0,"after":c}),
        json!({"partition":0,"before":c,"after":row(3,"south",25,6)}),
        json!({"partition":0,"before":a}),
        json!({"partition":1,"op":"watermark","ts":5}),
        json!({"partition":0,"op":"watermark","ts":20}),
    ];
    assert!(e.apply(&prefix).unwrap().is_empty());
    assert_eq!(e.watermark, Some(5));
    let (bytes, hash) = e.snapshot();
    let mut restored = Engine::restore(&p, &bytes, hash).unwrap();
    assert_eq!(restored.snapshot(), (bytes.clone(), hash));

    let late = json!({"partition":1,"before":row(2,"east",80,3),"after":row(2,"east",90,15)});
    let tail = [
        json!({"partition":1,"op":"watermark","ts":12}),
        late.clone(),
        json!({"partition":0,"after":row(4,"west",7,11)}),
        json!({"partition":1,"op":"watermark","ts":22}),
        json!({"partition":0,"op":"watermark","ts":25}),
        json!({"partition":1,"op":"end"}),
        json!({"partition":0,"op":"end"}),
    ];
    let expected = vec![
        json!({"region":"east","windowStart":0,"windowEnd":10,"sum":80}),
        json!({"region":"south","windowStart":0,"windowEnd":10,"sum":25}),
        json!({"op":"late","watermark":12,"change":late}),
        json!({"region":"west","windowStart":10,"windowEnd":20,"sum":7}),
    ];
    let out = e.apply(&tail).unwrap();
    assert_eq!(out, expected);
    let restored_out = restored.apply(&tail).unwrap();
    assert_eq!(restored_out, expected);
    assert_eq!(e.snapshot(), restored.snapshot());
    assert_eq!(e.watermark, Some(i64::MAX));
    assert!(e.rows.is_empty());
}

#[test]
fn restore_rejects_tampered_format_plan_and_state_then_replays_original() {
    let mut p = plan(Window::Tumbling);
    p.partitions = 2;
    let mut e = Engine::new(p.clone()).unwrap();
    let seed = [
        json!({"partition":0,"after":row(1,"x",5,1)}),
        json!({"partition":1,"after":row(2,"y",7,15)}),
        json!({"partition":0,"op":"watermark","ts":5}),
        json!({"partition":1,"op":"watermark","ts":6}),
    ];
    assert!(e.apply(&seed).unwrap().is_empty());
    assert_eq!(e.watermark, Some(5));
    let (bytes, hash) = e.snapshot();
    let (format, state): (String, Engine) = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(format, "flowra.stream@1");

    let mut flipped = bytes.clone();
    let last = flipped.len() - 1;
    flipped[last] ^= 1;
    assert_eq!(
        Engine::restore(&p, &flipped, hash).unwrap_err(),
        "snapshot_corrupt"
    );
    assert_eq!(
        Engine::restore(&p, &bytes, [0; 32]).unwrap_err(),
        "snapshot_corrupt"
    );
    let oversized = vec![b' '; 16 * 1024 * 1024 + 1];
    let oversized_hash: [u8; 32] = Sha256::digest(&oversized).into();
    assert_eq!(
        Engine::restore(&p, &oversized, oversized_hash).unwrap_err(),
        "snapshot_corrupt"
    );
    let bad_json = b"{\"not\":\"a snapshot\"}";
    let bad_json_hash: [u8; 32] = Sha256::digest(bad_json).into();
    assert_eq!(
        Engine::restore(&p, bad_json, bad_json_hash).unwrap_err(),
        "invalid_snapshot"
    );

    let forge = |tag: &str, state: &Engine| {
        let bytes = serde_json::to_vec(&(tag, state)).unwrap();
        let digest: [u8; 32] = Sha256::digest(&bytes).into();
        (bytes, digest)
    };
    let (bad_format, bad_format_hash) = forge("flowra.stream@2", &state);
    assert_eq!(
        Engine::restore(&p, &bad_format, bad_format_hash).unwrap_err(),
        "incompatible_snapshot"
    );
    let mut other = p.clone();
    other.lateness += 1;
    assert_eq!(
        Engine::restore(&other, &bytes, hash).unwrap_err(),
        "incompatible_snapshot"
    );
    let mut wrong_clocks = state.clone();
    assert!(wrong_clocks.clocks.pop().is_some());
    let (bad_clocks, bad_clocks_hash) = forge("flowra.stream@1", &wrong_clocks);
    assert_eq!(
        Engine::restore(&p, &bad_clocks, bad_clocks_hash).unwrap_err(),
        "incompatible_snapshot"
    );
    let mut out_of_range = state.clone();
    out_of_range.rows.insert(
        "9".into(),
        Row {
            group: "\"z\"".into(),
            amount: 1,
            ts: i64::MAX,
        },
    );
    let (bad_ts, bad_ts_hash) = forge("flowra.stream@1", &out_of_range);
    assert_eq!(
        Engine::restore(&p, &bad_ts, bad_ts_hash).unwrap_err(),
        "incompatible_snapshot"
    );
    let mut too_many = state.clone();
    for i in 0..=MAX_ROWS {
        too_many.rows.insert(
            format!("k{i}"),
            Row {
                group: "\"z\"".into(),
                amount: 1,
                ts: 0,
            },
        );
    }
    assert!(too_many.rows.len() > MAX_ROWS);
    let (bad_rows, bad_rows_hash) = forge("flowra.stream@1", &too_many);
    assert_eq!(
        Engine::restore(&p, &bad_rows, bad_rows_hash).unwrap_err(),
        "incompatible_snapshot"
    );

    // Every rejection above left the original snapshot (and its plan) replayable.
    let mut replay = Engine::restore(&p, &bytes, hash).unwrap();
    assert_eq!(replay.snapshot(), (bytes.clone(), hash));
    let continuation = [
        json!({"partition":1,"after":row(3,"y",2,15)}),
        json!({"partition":1,"op":"watermark","ts":22}),
        json!({"partition":0,"op":"watermark","ts":22}),
    ];
    let mut original = e.clone();
    let expected = original.apply(&continuation).unwrap();
    assert_eq!(
        expected,
        vec![
            json!({"region":"x","windowStart":0,"windowEnd":10,"sum":5}),
            json!({"region":"y","windowStart":10,"windowEnd":20,"sum":9}),
        ]
    );
    assert_eq!(replay.apply(&continuation).unwrap(), expected);
    assert_eq!(replay.snapshot(), original.snapshot());
}

#[test]
fn capacity_limits_bound_batch_rows_and_results_atomically() {
    // One record above the per-call batch limit is rejected before any work.
    let mut e = Engine::new(plan(Window::Changes)).unwrap();
    let snapshot = e.snapshot();
    let too_many: Vec<Value> = (0..=MAX_RESULTS)
        .map(|i| json!({"after": row(i as i64, "g", 1, 0)}))
        .collect();
    assert_eq!(e.apply(&too_many).unwrap_err(), (0, "batch_limit"));
    assert_eq!(snapshot, e.snapshot());

    // MAX_ROWS rows fit exactly; the next insert fails without partial state.
    let mut e = Engine::new(plan(Window::Changes)).unwrap();
    for batch in 0..(MAX_ROWS / MAX_RESULTS) {
        let rows: Vec<Value> = (0..MAX_RESULTS)
            .map(|i| {
                let id = (batch * MAX_RESULTS + i) as i64;
                json!({"after": row(id, "g", 1, 0)})
            })
            .collect();
        assert_eq!(e.apply(&rows).unwrap().len(), MAX_RESULTS);
    }
    assert_eq!(e.rows.len(), MAX_ROWS);
    let snapshot = e.snapshot();
    assert_eq!(
        e.apply(&[json!({"after": row(MAX_ROWS as i64, "g", 1, 0)})])
            .unwrap_err(),
        (0, "capacity_exceeded")
    );
    assert_eq!(snapshot, e.snapshot());
    assert_eq!(e.rows.len(), MAX_ROWS);

    // MAX_RESULTS outputs fit exactly, and one more is rejected atomically.
    let mut p = plan(Window::Tumbling);
    p.partitions = 1;
    let mut exact = Engine::new(p.clone()).unwrap();
    let rows_at_limit: Vec<Value> = (0..MAX_RESULTS)
        .map(|i| json!({"after": row(i as i64, "g", 1, i as i64 * 10)}))
        .collect();
    assert!(exact.apply(&rows_at_limit).unwrap().is_empty());
    let out = exact.apply(&[wm(100_000)]).unwrap();
    assert_eq!(out.len(), MAX_RESULTS);
    assert_eq!(out[0]["windowEnd"], json!(10));
    assert_eq!(
        out[MAX_RESULTS - 1]["windowEnd"],
        json!(MAX_RESULTS as i64 * 10)
    );
    assert!(exact.rows.is_empty());

    let mut over = Engine::new(p).unwrap();
    assert!(over.apply(&rows_at_limit).unwrap().is_empty());
    assert!(
        over.apply(&[json!({"after": row(MAX_RESULTS as i64, "g", 1, MAX_RESULTS as i64 * 10)})])
            .unwrap()
            .is_empty()
    );
    assert_eq!(over.rows.len(), MAX_RESULTS + 1);
    let snapshot = over.snapshot();
    assert_eq!(
        over.apply(&[wm(100_000)]).unwrap_err(),
        (0, "capacity_exceeded")
    );
    assert_eq!(snapshot, over.snapshot());
    assert_eq!(over.watermark, None);

    // Session windows rebuild every due session in one pass and obey the same bound.
    let mut sessions = Engine::new(plan(Window::Session)).unwrap();
    assert!(sessions.apply(&rows_at_limit).unwrap().is_empty());
    assert!(
        sessions
            .apply(&[json!({"after": row(MAX_RESULTS as i64, "g", 1, MAX_RESULTS as i64 * 10)})])
            .unwrap()
            .is_empty()
    );
    assert_eq!(sessions.rows.len(), MAX_RESULTS + 1);
    let snapshot = sessions.snapshot();
    assert_eq!(
        sessions.apply(&[wm(100_000)]).unwrap_err(),
        (0, "capacity_exceeded")
    );
    assert_eq!(snapshot, sessions.snapshot());
    assert_eq!(sessions.watermark, None);
}

#[test]
fn handle_flushes_open_windows_on_preview_end_and_maps_paths() {
    let config = json!({
        "key":"id","group":"region","value":"amount","time":"ts",
        "window":"tumbling","size":10,"step":5,"lateness":2,"partitions":1
    });
    let request = |records: Value, config: Value| Request {
        api_version: "1".into(),
        operation: "transform".into(),
        config,
        input: json!({"records": records}),
    };

    let out = handle(request(
        json!([{"after": row(1, "x", 5, 15)}]),
        config.clone(),
    ))
    .unwrap();
    assert_eq!(
        out,
        json!({"records":[{"region":"x","windowStart":10,"windowEnd":20,"sum":5}]})
    );

    // An explicit end already flushed the windows, so auto-end must not end or emit twice.
    let out = handle(request(
        json!([{"after": row(1, "x", 5, 15)}, {"op":"end"}]),
        config.clone(),
    ))
    .unwrap();
    assert_eq!(
        out,
        json!({"records":[{"region":"x","windowStart":10,"windowEnd":20,"sum":5}]})
    );

    // A failed input points at the offending record.
    let err = handle(request(
        json!([
            {"after": row(1, "x", 5, 15)},
            {"before": row(1, "x", 9, 15)},
        ]),
        config.clone(),
    ))
    .unwrap_err();
    assert_eq!(err.code, "before_mismatch");
    assert_eq!(err.path.as_deref(), Some("/input/records/1"));

    let too_many: Vec<Value> = (0..=MAX_RESULTS)
        .map(|i| json!({"after": row(i as i64, "x", 1, 0)}))
        .collect();
    let err = handle(request(Value::Array(too_many), config)).unwrap_err();
    assert_eq!(err.code, "batch_limit");
    assert_eq!(err.path.as_deref(), Some("/input/records/0"));

    let err = handle(Request {
        api_version: "1".into(),
        operation: "transform".into(),
        config: json!({
            "key":"id","group":"region","value":"amount","time":"ts",
            "window":"tumbling","size":10,"step":5,"lateness":2,"partitions":1,
            "extra":true
        }),
        input: json!({"records": []}),
    })
    .unwrap_err();
    assert_eq!(err.code, "invalid_config");
    assert_eq!(err.path.as_deref(), Some("/config"));
}
