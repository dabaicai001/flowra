use super::*;
use crate::plan::{PlanError, PluginResolver, ResolvedPlugin, compile_request};
use serde_json::json;

struct NoPlugins;

impl PluginResolver for NoPlugins {
    fn resolve(&self, _id: &str, _version: &str) -> Result<ResolvedPlugin, PlanError> {
        Err(PlanError::new(
            "plugin_not_found",
            "",
            "unit tests of built-in operators have no plugin catalogue",
        ))
    }
}

fn compile(value: &Value) -> Result<CompiledPlan, PlanError> {
    let (_, plan) = compile_request(value, &|_id| Ok(None), &NoPlugins)?;
    Ok(plan)
}

fn summary_plan() -> Value {
    json!({
        "taskId": "orders-summary",
        "nodes": [
            {"id": "orders", "operator": {"id": "flowra.change-input", "version": 1}, "config": {"mode": "retract", "key": ["order_id"]}},
            {"id": "totals", "operator": {"id": "flowra.keyed-sum", "version": 1}, "config": {"groupBy": ["region"], "value": "amount"}},
            {"id": "encoded", "operator": {"id": "flowra.changelog-encode", "version": 1}},
            {"id": "out", "operator": {"id": "flowra.append-sink", "version": 1}}
        ],
        "edges": [
            {"from": "orders", "to": "totals"},
            {"from": "totals", "to": "encoded"},
            {"from": "encoded", "to": "out"}
        ]
    })
}

#[test]
fn sql_and_graph_have_identical_pins_and_changelog() {
    let sql = json!({"taskId":"sales","sqlKey":"id","sql":"SELECT region,SUM(amount) FROM orders GROUP BY region;"});
    let graph = json!({"taskId":"sales","nodes":[
        {"id":"orders","operator":{"id":"flowra.change-input","version":1},"config":{"mode":"retract","key":["id"]}},
        {"id":"aggregate","operator":{"id":"flowra.keyed-sum","version":1},"config":{"groupBy":["region"],"value":"amount"}},
        {"id":"output","operator":{"id":"flowra.changelog-sink","version":1}}
    ],"edges":[{"from":"orders","to":"aggregate"},{"from":"aggregate","to":"output"}]});
    let left = compile(&sql).unwrap();
    let right = compile(&graph).unwrap();
    assert_eq!(left, right);
    let mut a = ReferenceRunner::new(&left).unwrap();
    let mut b = ReferenceRunner::new(&right).unwrap();
    let old = json!({"id":1,"region":"a","amount":100});
    let new = json!({"id":1,"region":"b","amount":80});
    for record in [
        json!({"after":old}),
        json!({"before":old,"after":new}),
        json!({"before":new}),
    ] {
        a.feed("orders", std::slice::from_ref(&record)).unwrap();
        b.feed("orders", &[record]).unwrap();
        assert_eq!(a.outputs(), b.outputs());
        assert_eq!(a.state_digest(), b.state_digest());
    }
    assert_eq!(a.outputs()["output"].len(), 4);
    let window = json!({"taskId":"sales","sql":"select region,sum(amount) from orders group by region,tumble(ts,10)"});
    assert!(compile(&window).is_ok());
    for bad in [
        "SELECT * FROM x",
        "SELECT g,SUM(v) FROM t GROUP BY g; DELETE FROM t",
        "SELECT g,SUM(v) FROM t GROUP BY other",
        "SELECT g,SUM(v) FROM t GROUP BY g,TUMBLE(ts,0)",
    ] {
        assert!(compile(&json!({"taskId":"s","sql":bad})).is_err());
    }
    let mut both = sql;
    both["nodes"] = json!([]);
    assert_eq!(compile(&both).unwrap_err().path, "/sql");
}

fn window_plan() -> Value {
    json!({
        "taskId": "orders-window",
        "nodes": [
            {"id": "orders", "operator": {"id": "flowra.change-input", "version": 1}, "config": {"mode": "append"}},
            {"id": "windows", "operator": {"id": "flowra.tumbling-window", "version": 1}, "config": {"groupBy": ["region"], "value": "amount", "time": "tsMs", "sizeMs": 60000, "allowedLatenessMs": 5000}},
            {"id": "out", "operator": {"id": "flowra.append-sink", "version": 1}}
        ],
        "edges": [
            {"from": "orders", "to": "windows"},
            {"from": "windows", "to": "out"}
        ]
    })
}

fn change(before: Option<Value>, after: Option<Value>) -> Value {
    let mut object = Map::new();
    if let Some(before) = before {
        object.insert("before".into(), before);
    }
    if let Some(after) = after {
        object.insert("after".into(), after);
    }
    Value::Object(object)
}

#[test]
fn retracting_summary_withdraws_before_images_and_repeats_exactly() {
    let plan = compile(&summary_plan()).unwrap();
    let order =
        |region: &str, amount: i64| json!({"order_id": 1, "region": region, "amount": amount});
    let records = vec![
        change(None, Some(order("east", 100))),
        change(Some(order("east", 100)), Some(order("east", 80))),
        change(Some(order("east", 80)), Some(order("south", 80))),
        change(Some(order("south", 80)), None),
    ];
    let mut first = ReferenceRunner::new(&plan).unwrap();
    first.feed("orders", &records).unwrap();
    let op = |name: &str, before: Value, after: Value| json!({"op": name, "before": before, "after": after});
    let expected = vec![
        op("insert", json!(null), json!({"region": "east", "sum": 100})),
        op(
            "update",
            json!({"region": "east", "sum": 100}),
            json!({"region": "east", "sum": 80}),
        ),
        // A group change withdraws east before adding south; the two output
        // envelopes follow canonical group-key byte order (east, then south).
        op(
            "update",
            json!({"region": "east", "sum": 80}),
            json!({"region": "east", "sum": 0}),
        ),
        op("insert", json!(null), json!({"region": "south", "sum": 80})),
        op(
            "update",
            json!({"region": "south", "sum": 80}),
            json!({"region": "south", "sum": 0}),
        ),
    ];
    assert_eq!(first.outputs()["out"], expected);
    assert_eq!(
        first
            .state()
            .keyed_get("orders-summary/totals", &json!(["east"]), "sum")
            .unwrap(),
        Some(json!(0))
    );
    assert_eq!(
        first
            .state()
            .keyed_get("orders-summary/totals", &json!(["south"]), "sum")
            .unwrap(),
        Some(json!(0))
    );

    let mut second = ReferenceRunner::new(&plan).unwrap();
    second.feed("orders", &records).unwrap();
    assert_eq!(first.outputs(), second.outputs());
    assert_eq!(first.state_snapshot(), second.state_snapshot());
    assert_eq!(first.state_digest(), second.state_digest());
}

#[test]
fn independent_groups_and_cross_key_updates_are_exact() {
    let plan = compile(&summary_plan()).unwrap();
    let row = |id: i64, region: &str, amount: i64| json!({"order_id": id, "region": region, "amount": amount});
    let records = vec![
        change(None, Some(row(1, "east", 100))),
        change(None, Some(row(2, "west", 50))),
        change(Some(row(1, "east", 100)), Some(row(1, "east", 80))),
        change(Some(row(2, "west", 50)), Some(row(2, "east", 60))),
        change(Some(row(1, "east", 80)), None),
    ];
    let mut runner = ReferenceRunner::new(&plan).unwrap();
    runner.feed("orders", &records).unwrap();
    let op = |name: &str, before: Value, after: Value| json!({"op": name, "before": before, "after": after});
    let expected = vec![
        op("insert", json!(null), json!({"region": "east", "sum": 100})),
        op("insert", json!(null), json!({"region": "west", "sum": 50})),
        op(
            "update",
            json!({"region": "east", "sum": 100}),
            json!({"region": "east", "sum": 80}),
        ),
        // Cross-key update: west is withdrawn to 0 and east moves 80 -> 140.
        op(
            "update",
            json!({"region": "east", "sum": 80}),
            json!({"region": "east", "sum": 140}),
        ),
        op(
            "update",
            json!({"region": "west", "sum": 50}),
            json!({"region": "west", "sum": 0}),
        ),
        op(
            "update",
            json!({"region": "east", "sum": 140}),
            json!({"region": "east", "sum": 60}),
        ),
    ];
    assert_eq!(runner.outputs()["out"], expected);
}

#[test]
fn append_sums_accept_insert_only_streams_and_overflow_is_checked() {
    let plan = compile(&json!({
        "taskId": "append-sum",
        "nodes": [
            {"id": "rows", "operator": {"id": "flowra.change-input", "version": 1}, "config": {"mode": "append"}},
            {"id": "sums", "operator": {"id": "flowra.keyed-sum", "version": 1}, "config": {"groupBy": "region", "value": "amount"}},
            {"id": "log", "operator": {"id": "flowra.changelog-encode", "version": 1}},
            {"id": "out", "operator": {"id": "flowra.append-sink", "version": 1}}
        ],
        "edges": [
            {"from": "rows", "to": "sums"},
            {"from": "sums", "to": "log"},
            {"from": "log", "to": "out"}
        ]
    }))
    .unwrap();
    let mut runner = ReferenceRunner::new(&plan).unwrap();
    runner
        .feed(
            "rows",
            &[
                json!({"region": "east", "amount": 10}),
                json!({"region": "west", "amount": 7}),
                json!({"region": "east", "amount": 5}),
            ],
        )
        .unwrap();
    assert_eq!(
        runner.outputs()["out"],
        vec![
            json!({"op": "insert", "before": null, "after": {"region": "east", "sum": 10}}),
            json!({"op": "insert", "before": null, "after": {"region": "west", "sum": 7}}),
            json!({"op": "update", "before": {"region": "east", "sum": 10}, "after": {"region": "east", "sum": 15}}),
        ]
    );

    // Sums are signed 64-bit integers; overflow is visible and leaves state unchanged.
    let mut overflow = ReferenceRunner::new(&plan).unwrap();
    overflow
        .feed("rows", &[json!({"region": "east", "amount": i64::MAX})])
        .unwrap();
    let before = overflow.state_digest();
    let error = overflow
        .feed("rows", &[json!({"region": "east", "amount": 1})])
        .unwrap_err();
    assert_eq!(error.code, "numeric_overflow");
    assert_eq!(overflow.state_digest(), before);

    // Invalid rows and wrong source nodes are rejected with stable codes.
    let mut bad = ReferenceRunner::new(&plan).unwrap();
    for record in [
        json!({"region": "east", "amount": "ten"}),
        json!({"amount": 1}),
        json!({"region": "east"}),
        json!("not a record"),
    ] {
        let error = bad.feed("rows", std::slice::from_ref(&record)).unwrap_err();
        assert_eq!(error.code, "invalid_record", "{record}");
    }
    assert_eq!(
        bad.feed("sums", &[json!({"region": "east", "amount": 1})])
            .unwrap_err()
            .code,
        "invalid_source"
    );
}

#[test]
fn upsert_changes_need_explicit_encoding_and_never_feed_retracting_operators() {
    let upsert_plan = json!({
        "taskId": "upsert-encoded",
        "nodes": [
            {"id": "changes", "operator": {"id": "flowra.change-input", "version": 1}, "config": {"mode": "upsert", "key": ["order_id"]}},
            {"id": "encoded", "operator": {"id": "flowra.changelog-encode", "version": 1}},
            {"id": "log", "operator": {"id": "flowra.append-sink", "version": 1}}
        ],
        "edges": [
            {"from": "changes", "to": "encoded"},
            {"from": "encoded", "to": "log"}
        ]
    });
    let plan = compile(&upsert_plan).unwrap();
    let mut runner = ReferenceRunner::new(&plan).unwrap();
    runner
        .feed(
            "changes",
            &[
                json!({"op": "insert", "key": {"order_id": 1}, "after": {"order_id": 1, "amount": 100}}),
                json!({"op": "update", "key": {"order_id": 1}, "after": {"order_id": 1, "amount": 80}}),
                json!({"op": "delete", "key": {"order_id": 1}}),
            ],
        )
        .unwrap();
    assert_eq!(
        runner.outputs()["log"],
        vec![
            json!({"op": "insert", "key": {"order_id": 1}, "after": {"order_id": 1, "amount": 100}}),
            json!({"op": "update", "key": {"order_id": 1}, "after": {"order_id": 1, "amount": 80}}),
            json!({"op": "delete", "key": {"order_id": 1}, "after": null}),
        ]
    );
    for bad in [
        json!({"op": "insert", "key": {"order_id": 1}}),
        json!({"op": "delete", "key": {"order_id": 1}, "after": {"order_id": 1}}),
        json!({"op": "replace", "key": {"order_id": 1}, "after": {}}),
        json!({"op": "insert", "key": {}, "after": {}}),
        json!({"op": "insert", "key": {"order_id": 1}, "after": {}, "before": {}}),
    ] {
        assert_eq!(
            runner
                .feed("changes", std::slice::from_ref(&bad))
                .unwrap_err()
                .code,
            "invalid_record",
            "{bad}"
        );
    }

    // An upsert stream (no before images) cannot feed a retracting sum.
    let invalid = json!({
        "taskId": "upsert-sum",
        "nodes": [
            {"id": "changes", "operator": {"id": "flowra.change-input", "version": 1}, "config": {"mode": "upsert", "key": ["order_id"]}},
            {"id": "sums", "operator": {"id": "flowra.keyed-sum", "version": 1}, "config": {"groupBy": ["region"], "value": "amount"}}
        ],
        "edges": [{"from": "changes", "to": "sums"}]
    });
    let error = compile(&invalid).unwrap_err();
    assert_eq!(error.code, "unsupported_change_mode");
    assert_eq!(error.path, "/edges/0");
    assert!(error.message.contains("upsert"));

    // A retracting aggregate cannot feed an append-only target directly.
    let invalid = json!({
        "taskId": "retract-to-append",
        "nodes": [
            {"id": "orders", "operator": {"id": "flowra.change-input", "version": 1}, "config": {"mode": "retract", "key": ["order_id"]}},
            {"id": "totals", "operator": {"id": "flowra.keyed-sum", "version": 1}, "config": {"groupBy": ["region"], "value": "amount"}},
            {"id": "out", "operator": {"id": "flowra.append-sink", "version": 1}}
        ],
        "edges": [
            {"from": "orders", "to": "totals"},
            {"from": "totals", "to": "out"}
        ]
    });
    let error = compile(&invalid).unwrap_err();
    assert_eq!(error.code, "unsupported_change_mode");
    assert_eq!(error.path, "/edges/1");
    assert!(error.message.contains("append-only"));

    // Retracting changes go straight to a sink that accepts them.
    let valid = json!({
        "taskId": "retract-sink",
        "nodes": [
            {"id": "orders", "operator": {"id": "flowra.change-input", "version": 1}, "config": {"mode": "retract", "key": ["order_id"]}},
            {"id": "out", "operator": {"id": "flowra.changelog-sink", "version": 1}}
        ],
        "edges": [{"from": "orders", "to": "out"}]
    });
    let plan = compile(&valid).unwrap();
    let mut runner = ReferenceRunner::new(&plan).unwrap();
    runner
        .feed(
            "orders",
            &[
                change(None, Some(json!({"order_id": 1}))),
                change(Some(json!({"order_id": 1})), None),
            ],
        )
        .unwrap();
    assert_eq!(runner.outputs()["out"].len(), 2);
}

#[test]
fn tumbling_window_fires_timers_once_and_reports_late_records() {
    let plan = compile(&window_plan()).unwrap();
    // The only terminal node is a sink, which produces no further stream.
    assert!(plan.outputs.is_empty());
    let mut runner = ReferenceRunner::new(&plan).unwrap();
    runner
        .feed(
            "orders",
            &[
                json!({"region": "east", "amount": 10, "tsMs": 1000}),
                json!({"region": "east", "amount": 5, "tsMs": 2000}),
                json!({"region": "east", "amount": 7, "tsMs": 61000}),
                json!({"region": "west", "amount": 3, "tsMs": 59000}),
            ],
        )
        .unwrap();
    assert_eq!(runner.advance_watermark(30000).unwrap(), 0);
    assert!(runner.outputs().get("out").is_none());
    assert_eq!(runner.advance_watermark(60000).unwrap(), 0);
    // Watermark 60000 is before the 65000 timer (window end + 5 s lateness),
    // so a late-but-allowed record still joins the open window.
    runner
        .feed(
            "orders",
            &[json!({"region": "east", "amount": 1, "tsMs": 1000})],
        )
        .unwrap();
    assert!(runner.late().is_empty());
    assert_eq!(runner.advance_watermark(65000).unwrap(), 2);
    assert_eq!(
        runner.outputs()["out"],
        vec![
            json!({"region": "east", "windowStart": 0, "windowEnd": 60000, "sum": 16}),
            json!({"region": "west", "windowStart": 0, "windowEnd": 60000, "sum": 3}),
        ]
    );
    // Once window end + lateness has been reached, a late record goes to
    // the observable side output and does not change closed state.
    runner
        .feed(
            "orders",
            &[json!({"region": "east", "amount": 100, "tsMs": 1000})],
        )
        .unwrap();
    assert_eq!(
        runner.late()["windows"],
        vec![json!({"region": "east", "amount": 100, "tsMs": 1000})]
    );
    assert_eq!(runner.outputs()["out"].len(), 2);
    assert_eq!(runner.advance_watermark(125000).unwrap(), 1);
    assert_eq!(
        runner.outputs()["out"][2],
        json!({"region": "east", "windowStart": 60000, "windowEnd": 120000, "sum": 7})
    );
    assert_eq!(runner.advance_watermark(200000).unwrap(), 0);
    assert_eq!(runner.outputs()["out"].len(), 3);
    assert_eq!(
        runner.advance_watermark(199999).unwrap_err().code,
        "watermark_regression"
    );

    // Repeating the same input from scratch yields identical outputs,
    // late records and state digest.
    let mut repeat = ReferenceRunner::new(&plan).unwrap();
    repeat
        .feed(
            "orders",
            &[
                json!({"region": "east", "amount": 10, "tsMs": 1000}),
                json!({"region": "east", "amount": 5, "tsMs": 2000}),
                json!({"region": "east", "amount": 7, "tsMs": 61000}),
                json!({"region": "west", "amount": 3, "tsMs": 59000}),
            ],
        )
        .unwrap();
    repeat.advance_watermark(60000).unwrap();
    repeat
        .feed(
            "orders",
            &[json!({"region": "east", "amount": 1, "tsMs": 1000})],
        )
        .unwrap();
    repeat.advance_watermark(65000).unwrap();
    repeat
        .feed(
            "orders",
            &[json!({"region": "east", "amount": 100, "tsMs": 1000})],
        )
        .unwrap();
    repeat.advance_watermark(125000).unwrap();
    repeat.advance_watermark(200000).unwrap();
    assert_eq!(runner.outputs(), repeat.outputs());
    assert_eq!(runner.late(), repeat.late());
    assert_eq!(runner.state_digest(), repeat.state_digest());
}

#[test]
fn snapshot_restore_preserves_window_state_and_pending_timers() {
    let plan = compile(&window_plan()).unwrap();
    let records = vec![
        json!({"region": "east", "amount": 10, "tsMs": 1000}),
        json!({"region": "east", "amount": 5, "tsMs": 2000}),
        json!({"region": "west", "amount": 3, "tsMs": 59000}),
        json!({"region": "east", "amount": 7, "tsMs": 61000}),
    ];
    let mut uninterrupted = ReferenceRunner::new(&plan).unwrap();
    uninterrupted.feed("orders", &records).unwrap();
    uninterrupted.advance_watermark(60000).unwrap();
    uninterrupted
        .feed(
            "orders",
            &[json!({"region": "east", "amount": 1, "tsMs": 1000})],
        )
        .unwrap();
    let snapshot = uninterrupted.state_snapshot();
    assert_eq!(snapshot["timers"].as_array().unwrap().len(), 3);

    let mut restored = ReferenceRunner::restore(&plan, &snapshot).unwrap();
    assert_eq!(restored.state_snapshot(), snapshot);
    assert!(restored.outputs().is_empty());
    for runner in [&mut uninterrupted, &mut restored] {
        assert_eq!(runner.advance_watermark(65000).unwrap(), 2);
        assert_eq!(runner.advance_watermark(125000).unwrap(), 1);
        assert_eq!(runner.advance_watermark(130000).unwrap(), 0);
    }
    assert_eq!(restored.outputs(), uninterrupted.outputs());
    assert_eq!(restored.state_snapshot(), uninterrupted.state_snapshot());
    assert_eq!(restored.state_digest(), uninterrupted.state_digest());

    // Wrong encoding and malformed records are visible errors.
    let mut wrong = snapshot.clone();
    wrong["encoding"] = json!("flowra-state@999");
    assert_eq!(
        ReferenceRunner::restore(&plan, &wrong).unwrap_err().code,
        "unsupported_state_encoding"
    );
    let mut runner = ReferenceRunner::new(&plan).unwrap();
    for bad in [
        json!({"region": "east", "amount": 1.5, "tsMs": 1000}),
        json!({"region": "east", "tsMs": 1000}),
        json!({"region": "east", "amount": 1}),
        json!({"region": "east", "amount": 1, "tsMs": "soon"}),
        json!([1, 2, 3]),
    ] {
        let error = runner
            .feed("orders", std::slice::from_ref(&bad))
            .unwrap_err();
        assert_eq!(error.code, "invalid_record", "{bad}");
    }
}

#[test]
fn same_input_partition_produces_the_same_outputs_and_state() {
    let plan = compile(&summary_plan()).unwrap();
    let mut records = Vec::new();
    for id in 1_i64..=300 {
        let region = match id % 3 {
            0 => "east",
            1 => "west",
            _ => "south",
        };
        let amount = (id * 37) % 1000;
        records.push(change(
            None,
            Some(json!({"order_id": id, "region": region, "amount": amount})),
        ));
    }
    let run = || {
        let mut runner = ReferenceRunner::new(&plan).unwrap();
        runner.feed("orders", &records).unwrap();
        (
            runner.outputs().clone(),
            runner.state_snapshot(),
            runner.state_digest(),
        )
    };
    let first = run();
    let second = run();
    assert_eq!(first, second);
    assert_eq!(first.0["out"].len(), 300);
    for region in ["east", "west", "south"] {
        let expected: i64 = (1_i64..=300)
            .filter(|id| matches!((id % 3, region), (0, "east") | (1, "west") | (2, "south")))
            .map(|id| (id * 37) % 1000)
            .sum();
        assert_eq!(
            first.1["keyedValues"]
                .as_array()
                .unwrap()
                .iter()
                .find(|entry| entry["key"] == json!([region]))
                .unwrap()["value"],
            json!(expected)
        );
    }
    // Records delivered to operators are bounded.
    let mut limited = ReferenceRunner::new(&plan).unwrap();
    let many: Vec<Value> = (0..=MAX_REFERENCE_RECORDS)
        .map(|id| {
            change(
                None,
                Some(json!({"order_id": id, "region": "east", "amount": 1})),
            )
        })
        .collect();
    let error = limited.feed("orders", &many).unwrap_err();
    assert_eq!(error.code, "reference_limit_exceeded");
}
