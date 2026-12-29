use super::*;

fn step(run: &mut Run, plan: &CompiledPlan, event: Value, mode: &str) -> Vec<Value> {
    run.page = vec![json!({"seq":run.next,"event":event})];
    let mut output = Vec::new();
    for unit in 0..run.units {
        let part = engine::process(
            plan,
            UnitScope::new(engine::layout(run.units), unit).unwrap(),
            &run.states[unit as usize],
            &run.page,
            mode,
            &mut |_, _| panic!("unexpected lookup"),
        )
        .unwrap();
        output.extend(run.accept(plan, unit, part).unwrap());
    }
    output
}

#[test]
fn window_migration_preserves_timers_and_late_port() {
    let plan = compile_builtin(&json!({"taskId":"sales","sql":"SELECT region,SUM(amount) FROM orders GROUP BY region,TUMBLE(ts,100)"})).unwrap();
    let mut run = Run::new(plan.digest.clone(), 1, 0).unwrap();
    let wrap = |m: Value| json!({"op":"INSERT","after":{"message":m}});
    let event = wrap(json!({"input":"orders","record":{"region":"north","amount":9,"ts":15}}));
    assert!(step(&mut run, &plan, event.clone(), "envelope").is_empty());
    run.transition(&plan, 3).unwrap();
    assert!(step(&mut run, &plan, event.clone(), "envelope").is_empty());
    let rows = step(&mut run, &plan, wrap(json!({"watermark":101})), "envelope");
    assert_eq!(
        rows,
        [
            json!({"sourceSeq":2,"port":"output","record":{"region":"north","windowStart":0,"windowEnd":100,"sum":18}})
        ]
    );
    run.transition(&plan, 1).unwrap();
    assert_eq!(step(&mut run, &plan, event, "envelope")[0]["port"], "late");
    assert!(step(&mut run, &plan, wrap(json!({"watermark":300})), "envelope").is_empty());
}

#[test]
fn cdc_move_between_shards_and_delete() {
    use flowra::plan::key::assign_key;
    let plan = compile_builtin(&json!({"taskId":"sales","sqlKey":"id","sql":"SELECT region,SUM(amount) FROM orders GROUP BY region"})).unwrap();
    let mut run = Run::new(plan.digest.clone(), 2, 0).unwrap();
    let owner = |i| assign_key(&json!([i]), &engine::layout(2)).unwrap().1;
    let other = (1..100).find(|&n| owner(n) != owner(0)).unwrap();
    let old = json!({"id":4,"region":0,"amount":17});
    let new = json!({"id":4,"region":other,"amount":19});
    let rows = step(&mut run, &plan, json!({"op":"SNAPSHOT","after":old}), "cdc");
    assert_eq!(rows[0]["record"]["after"]["sum"], 17);
    let mut rows = step(
        &mut run,
        &plan,
        json!({"op":"UPDATE","before":old,"after":new}),
        "cdc",
    );
    rows.sort_by_key(|row| row["record"]["after"]["region"].as_i64());
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["record"]["after"]["sum"], 0);
    assert_eq!(rows[1]["record"]["after"]["sum"], 19);
    run.transition(&plan, 1).unwrap();
    let rows = step(&mut run, &plan, json!({"op":"DELETE","before":new}), "cdc");
    assert_eq!(rows[0]["record"]["after"]["sum"], 0);
    assert_eq!((run.next, run.sent), (3, 4));
}

#[test]
fn interval_join_keeps_buffered_rows_across_scale_out() {
    let plan=compile_builtin(&json!({"taskId":"sales","sql":
        "SELECT * FROM orders o JOIN shipments s ON o.region = s.region AND s.ts BETWEEN o.ts - 100 AND o.ts + 100"})).unwrap();
    let mut run = Run::new(plan.digest.clone(), 1, 0).unwrap();
    let event = |input: &str, ts: i64| json!({"op":"INSERT","after":{"message":{"input":input,"record":{"region":"east","ts":ts}}}});
    assert!(step(&mut run, &plan, event("orders", 100), "envelope").is_empty());
    run.transition(&plan, 3).unwrap();
    let rows = step(&mut run, &plan, event("shipments", 150), "envelope");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["record"]["left"]["ts"], 100);
    assert_eq!(rows[0]["record"]["right"]["ts"], 150);
}

#[test]
fn lookup_profile_is_pinned_and_fails_closed() {
    use flowra::plan::stream::ReferenceRunner;
    let sql = "SELECT o.*,r.name FROM orders o JOIN LOOKUP regions r ON o.region = r.id";
    let plan_for =
        |suffix: &str| compile_builtin(&json!({"taskId":"sales","sql":format!("{sql} {suffix}")}));
    let plan = plan_for("FETCH PROFILE catalog").unwrap();
    assert_ne!(plan.digest, plan_for("").unwrap().digest);
    for suffix in [
        "FETCH catalog",
        "AND FETCH PROFILE catalog",
        "FETCH PROFILE catalog extra",
    ] {
        assert!(plan_for(suffix).is_err());
    }
    let rows = [json!({"region":8})];
    let mut runner = ReferenceRunner::new(&plan).unwrap();
    assert_eq!(
        runner.feed("orders", &rows).unwrap_err().code,
        "lookup_unavailable"
    );
    runner
        .feed_with_lookup("orders", &rows, &mut |alias, key| {
            assert_eq!(alias, "catalog");
            assert_eq!(*key, json!({"id":8}));
            Ok(None)
        })
        .unwrap();
    assert!(runner.outputs().is_empty());
    for invalid in [json!({"id":9,"name":"wrong"}), json!({"id":8})] {
        assert!(
            runner
                .feed_with_lookup("orders", &rows, &mut |_, _| Ok(Some(invalid.clone())))
                .is_err()
        );
    }
    runner
        .feed_with_lookup("orders", &rows, &mut |_, _| {
            Ok(Some(json!({"id":8,"name":"eight"})))
        })
        .unwrap();
    runner.feed("orders", &rows).unwrap();
    assert_eq!(runner.outputs()["output"].len(), 2);
}

#[test]
fn store_timeouts_are_bounded_and_keep_their_failure_code() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    for code in ["stream_store_unavailable", "stream_commit_unknown"] {
        let started = Instant::now();
        let outcome = runtime.block_on(bounded_store(
            std::future::pending::<Result<()>>(),
            Duration::from_millis(40),
            code,
        ));
        assert_eq!(outcome, Err(code));
        assert!(started.elapsed() < Duration::from_secs(2));
    }
}
