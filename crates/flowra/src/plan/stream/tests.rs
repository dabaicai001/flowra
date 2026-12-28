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

fn operator_list(snapshot: &Value, state_id: &str, name: &str) -> Vec<Value> {
    snapshot["operatorLists"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|entry| entry["stateId"] == state_id && entry["name"] == name)
        .and_then(|entry| entry["values"].as_array().cloned())
        .unwrap_or_default()
}

fn interval_join_plan() -> Value {
    json!({
        "taskId": "orders-shipments-interval",
        "nodes": [
            {"id": "orders", "operator": {"id": "flowra.change-input", "version": 1}, "config": {"mode": "append"}},
            {"id": "shipments", "operator": {"id": "flowra.change-input", "version": 1}, "config": {"mode": "append"}},
            {"id": "join", "operator": {"id": "flowra.interval-join", "version": 1}, "config": {
                "leftInput": "orders",
                "rightInput": "shipments",
                "leftKey": ["order_id", "region"],
                "rightKey": ["order_id", "region"],
                "leftTime": "ts",
                "rightTime": "ts",
                "boundMs": 60000,
                "allowedLatenessMs": 5000
            }},
            {"id": "output", "operator": {"id": "flowra.append-sink", "version": 1}}
        ],
        "edges": [
            {"from": "orders", "to": "join"},
            {"from": "shipments", "to": "join"},
            {"from": "join", "to": "output"}
        ]
    })
}

fn interval_row(order_id: i64, region: &str, ts: i64, tag: &str) -> Value {
    json!({"order_id": order_id, "region": region, "ts": ts, "tag": tag})
}

fn pair(left: &Value, right: &Value) -> Value {
    json!({"left": left, "right": right})
}

fn run_interval_scenario(plan: &CompiledPlan) -> ReferenceRunner {
    let state_id = "orders-shipments-interval/join";
    let l1 = interval_row(1, "east", 100000, "l1");
    let l2 = interval_row(2, "east", 140000, "l2");
    let l3 = interval_row(3, "east", 300000, "l3");
    let r1 = interval_row(1, "east", 100000, "r1");
    let r2 = interval_row(1, "east", 160000, "r2");
    let r3 = interval_row(1, "east", 160001, "r3");
    let r4 = interval_row(1, "west", 100000, "r4");
    let r5 = interval_row(2, "east", 200000, "r5");
    let r6 = interval_row(3, "east", 360000, "r6");
    let r7 = interval_row(3, "east", 360001, "r7");
    let r8 = interval_row(3, "east", 300001, "r8");
    let mut runner = ReferenceRunner::new(plan).unwrap();

    // Right side arrives first; buffered rows produce nothing until the left
    // side arrives through a match.
    runner
        .feed(
            "shipments",
            &[r1.clone(), r2.clone(), r3.clone(), r4.clone(), r5.clone()],
        )
        .unwrap();
    assert!(runner.outputs().is_empty());

    runner
        .feed("orders", &[l1.clone(), l2.clone(), l3.clone()])
        .unwrap();
    // L1 matches R1 (0 ms) and R2 (boundary 60000 ms) but not R3 (60001 ms),
    // R4 (different region key) or R5 (different order id). L2 matches R5 on
    // the inclusive 60000 ms boundary.
    assert_eq!(
        runner.outputs()["output"],
        vec![pair(&l1, &r1), pair(&l1, &r2), pair(&l2, &r5),]
    );

    // Watermark 200000 expires everything with `ts + 60000 + 5000 < 200000`.
    assert_eq!(runner.advance_watermark(200000).unwrap(), 0);
    let snapshot = runner.state_snapshot();
    assert_eq!(
        operator_list(&snapshot, state_id, "left_rows"),
        vec![
            json!({"row": l2, "time": 140000}),
            json!({"row": l3, "time": 300000}),
        ]
    );
    assert_eq!(
        operator_list(&snapshot, state_id, "right_rows"),
        vec![
            json!({"row": r2, "time": 160000}),
            json!({"row": r3, "time": 160001}),
            json!({"row": r5, "time": 200000}),
        ]
    );

    // Late records on either side are observable and never re-open state.
    let late_l1 = interval_row(1, "east", 100000, "late-l1");
    let late_r1 = interval_row(1, "east", 100000, "late-r1");
    runner
        .feed("orders", std::slice::from_ref(&late_l1))
        .unwrap();
    runner
        .feed("shipments", std::slice::from_ref(&late_r1))
        .unwrap();
    assert_eq!(runner.outputs()["output"].len(), 3);
    assert_eq!(
        runner.late()["join"],
        vec![late_l1.clone(), late_r1.clone()]
    );

    // Right rows arriving after the left buffer already holds L3.
    runner
        .feed("shipments", &[r6.clone(), r7.clone(), r8.clone()])
        .unwrap();
    assert_eq!(runner.outputs()["output"].len(), 5);

    // At watermark 365000 the L3 row (expiry 365000) is retained: the row is
    // still valid exactly at its expiry instant, so a new L3-like row can
    // still match. R2/R3/R5 and L2 have been cleaned from both buffers.
    runner.advance_watermark(365000).unwrap();
    let snapshot = runner.state_snapshot();
    assert_eq!(
        operator_list(&snapshot, state_id, "left_rows"),
        vec![json!({"row": l3, "time": 300000})]
    );
    assert_eq!(
        operator_list(&snapshot, state_id, "right_rows"),
        vec![
            json!({"row": r6, "time": 360000}),
            json!({"row": r7, "time": 360001}),
            json!({"row": r8, "time": 300001}),
        ]
    );
    let l3_again = interval_row(3, "east", 300000, "l3-again");
    runner
        .feed("orders", std::slice::from_ref(&l3_again))
        .unwrap();
    assert_eq!(runner.outputs()["output"].len(), 7);

    // One tick later L3 is cleaned; R8 (expiry 365001) still survives.
    runner.advance_watermark(365001).unwrap();
    let snapshot = runner.state_snapshot();
    assert!(operator_list(&snapshot, state_id, "left_rows").is_empty());
    assert_eq!(operator_list(&snapshot, state_id, "right_rows").len(), 3);
    let l3_late = interval_row(3, "east", 300000, "l3-late");
    runner
        .feed("orders", std::slice::from_ref(&l3_late))
        .unwrap();
    assert_eq!(runner.late()["join"], vec![late_l1, late_r1, l3_late]);

    runner.advance_watermark(425001).unwrap();
    assert_eq!(
        operator_list(&runner.state_snapshot(), state_id, "right_rows"),
        vec![json!({"row": r7, "time": 360001})]
    );
    runner.advance_watermark(425002).unwrap();
    let snapshot = runner.state_snapshot();
    assert!(operator_list(&snapshot, state_id, "right_rows").is_empty());
    assert!(
        snapshot["operatorLists"]
            .as_array()
            .unwrap()
            .iter()
            .all(|entry| entry["stateId"] != state_id)
    );
    assert_eq!(
        runner.outputs()["output"],
        vec![
            pair(&l1, &r1),
            pair(&l1, &r2),
            pair(&l2, &r5),
            pair(&l3, &r6),
            pair(&l3, &r8),
            pair(&l3_again, &r6),
            pair(&l3_again, &r8),
        ]
    );
    assert_eq!(
        runner.advance_watermark(425001).unwrap_err().code,
        "watermark_regression"
    );
    runner
}

#[test]
fn interval_join_orders_both_sides_cleans_state_and_reports_late() {
    let plan = compile(&interval_join_plan()).unwrap();
    let first = run_interval_scenario(&plan);
    let second = run_interval_scenario(&plan);
    assert_eq!(first.outputs(), second.outputs());
    assert_eq!(first.late(), second.late());
    assert_eq!(first.state_snapshot(), second.state_snapshot());
    assert_eq!(first.state_digest(), second.state_digest());
    assert_eq!(first.outputs()["output"].len(), 7);
    assert_eq!(first.late()["join"].len(), 3);
}

#[test]
fn interval_join_snapshot_restore_continues_identically() {
    let plan = compile(&interval_join_plan()).unwrap();
    let l1 = interval_row(3, "east", 300000, "l1");
    let r1 = interval_row(3, "east", 350000, "r1");
    let r2 = interval_row(3, "east", 360000, "r2");
    let late = interval_row(3, "east", 300000, "late");
    let l4 = interval_row(3, "east", 365000, "l4");

    let mut uninterrupted = ReferenceRunner::new(&plan).unwrap();
    uninterrupted
        .feed("orders", std::slice::from_ref(&l1))
        .unwrap();
    uninterrupted
        .feed("shipments", std::slice::from_ref(&r1))
        .unwrap();
    assert_eq!(uninterrupted.outputs()["output"], vec![pair(&l1, &r1)]);
    let snapshot = uninterrupted.state_snapshot();
    let mut restored = ReferenceRunner::restore(&plan, &snapshot).unwrap();
    assert_eq!(restored.state_snapshot(), snapshot);
    assert!(restored.outputs().is_empty());
    assert!(restored.late().is_empty());

    for runner in [&mut uninterrupted, &mut restored] {
        assert_eq!(runner.advance_watermark(360000).unwrap(), 0);
        runner.feed("shipments", std::slice::from_ref(&r2)).unwrap();
        runner.advance_watermark(365001).unwrap();
        runner.feed("orders", std::slice::from_ref(&late)).unwrap();
        runner.feed("orders", std::slice::from_ref(&l4)).unwrap();
        runner.advance_watermark(430001).unwrap();
    }
    // The restored runner only knows outputs produced after the snapshot.
    assert_eq!(restored.outputs()["output"].len(), 3);
    assert_eq!(
        restored.outputs()["output"],
        vec![pair(&l1, &r2), pair(&l4, &r1), pair(&l4, &r2)]
    );
    assert_eq!(
        restored.outputs()["output"],
        uninterrupted.outputs()["output"][1..]
    );
    assert_eq!(restored.late(), uninterrupted.late());
    assert_eq!(restored.late()["join"], vec![late]);
    assert_eq!(restored.state_snapshot(), uninterrupted.state_snapshot());
    assert_eq!(restored.state_digest(), uninterrupted.state_digest());
}

#[test]
fn interval_join_invalid_records_are_rejected_without_state_changes() {
    let plan = compile(&interval_join_plan()).unwrap();
    let mut runner = ReferenceRunner::new(&plan).unwrap();
    let before = runner.state_digest();
    for bad in [
        json!({"order_id": 1, "region": "east"}),
        json!({"order_id": 1, "ts": 1000}),
        json!({"order_id": 1, "region": "east", "ts": "soon"}),
        json!({"order_id": 1, "region": "east", "ts": i64::MAX}),
    ] {
        let error = runner
            .feed("orders", std::slice::from_ref(&bad))
            .unwrap_err();
        assert_eq!(error.code, "invalid_record", "{bad}");
        assert_eq!(runner.state_digest(), before, "{bad}");
        assert!(runner.outputs().is_empty());
    }
    let error = runner.feed("orders", &[json!([1, 2, 3])]).unwrap_err();
    assert_eq!(error.code, "invalid_record");
    assert_eq!(runner.state_digest(), before);

    // Valid rows change state; subsequent malformed input cannot corrupt it.
    runner
        .feed(
            "orders",
            &[json!({"order_id": 1, "region": "east", "ts": 1000})],
        )
        .unwrap();
    let after_valid = runner.state_digest();
    assert_ne!(after_valid, before);
    let error = runner
        .feed("shipments", &[json!({"ts": 1000})])
        .unwrap_err();
    assert_eq!(error.code, "invalid_record");
    assert_eq!(runner.state_digest(), after_valid);
    assert_eq!(
        runner.feed("join", &[json!({})]).unwrap_err().code,
        "invalid_source"
    );
}

fn lookup_join_plan() -> Value {
    json!({
        "taskId": "orders-regions-lookup",
        "nodes": [
            {"id": "orders", "operator": {"id": "flowra.change-input", "version": 1}, "config": {"mode": "append"}},
            {"id": "regions", "operator": {"id": "flowra.change-input", "version": 1}, "config": {"mode": "upsert", "key": ["id"]}},
            {"id": "join", "operator": {"id": "flowra.lookup-join", "version": 1}, "config": {
                "leftInput": "orders",
                "rightInput": "regions",
                "leftKey": ["region"],
                "rightKey": ["id"],
                "onMiss": "null",
                "rightTime": "updatedAt",
                "ttlMs": 10000
            }},
            {"id": "output", "operator": {"id": "flowra.append-sink", "version": 1}}
        ],
        "edges": [
            {"from": "orders", "to": "join"},
            {"from": "regions", "to": "join"},
            {"from": "join", "to": "output"}
        ]
    })
}

#[test]
fn database_lookup_sql_pins_the_same_binding_as_the_graph() {
    let mut graph = lookup_join_plan();
    graph["nodes"][2]["config"]["lookupProfile"] = json!("catalog");
    let sql = json!({"taskId":"orders-regions-lookup",
        "sql":"SELECT * FROM orders o LEFT JOIN LOOKUP regions r ON o.region = r.id TTL 10000 TIME updatedAt FETCH PROFILE catalog"});
    assert_eq!(compile(&sql).unwrap(), compile(&graph).unwrap());
    graph["nodes"][2]["config"]["lookupProfile"] = json!("unsafe.table");
    assert!(compile(&graph).is_err());
}

fn run_lookup_ttl_scenario(plan: &CompiledPlan) -> ReferenceRunner {
    let state_id = "orders-regions-lookup/join";
    let east = json!({"id": "east", "name": "East", "updatedAt": 1000});
    let east2 = json!({"id": "east", "name": "East-2", "updatedAt": 2000});
    let west = json!({"id": "west", "name": "West", "updatedAt": 1000});
    let south = json!({"id": "south", "name": "South", "updatedAt": 3000});
    let upsert = |op: &str, id: &str, after: Option<&Value>| match after {
        Some(after) => json!({"op": op, "key": {"id": id}, "after": after}),
        None => json!({"op": op, "key": {"id": id}}),
    };
    let mut runner = ReferenceRunner::new(plan).unwrap();
    runner
        .feed(
            "regions",
            &[
                upsert("insert", "east", Some(&east)),
                upsert("insert", "west", Some(&west)),
                upsert("insert", "south", Some(&south)),
            ],
        )
        .unwrap();
    let snapshot = runner.state_snapshot();
    assert_eq!(
        operator_list(&snapshot, state_id, "entries"),
        vec![
            json!({"key": ["east"], "row": east, "time": 1000}),
            json!({"key": ["west"], "row": west, "time": 1000}),
            json!({"key": ["south"], "row": south, "time": 3000}),
        ]
    );
    let order = |id: i64, region: &str| json!({"order_id": id, "region": region});
    let expected_hit = |order: &Value, lookup: &Value| json!({"main": order, "lookup": lookup});
    let expected_miss = |order: &Value| json!({"main": order, "lookup": null});

    let order1 = order(1, "east");
    let order2 = order(2, "north");
    runner
        .feed("orders", std::slice::from_ref(&order1))
        .unwrap();
    assert_eq!(
        runner.outputs()["output"].last().unwrap(),
        &expected_hit(&order1, &east)
    );
    runner
        .feed("orders", std::slice::from_ref(&order2))
        .unwrap();
    assert_eq!(
        runner.outputs()["output"].last().unwrap(),
        &expected_miss(&order2)
    );

    // Upsert update replaces the lookup row in place.
    runner
        .feed("regions", &[upsert("update", "east", Some(&east2))])
        .unwrap();
    let order3 = order(3, "east");
    runner
        .feed("orders", std::slice::from_ref(&order3))
        .unwrap();
    assert_eq!(
        runner.outputs()["output"].last().unwrap(),
        &expected_hit(&order3, &east2)
    );

    // Upsert delete removes the lookup row; new main rows miss, old outputs
    // are not rewritten.
    runner
        .feed("regions", &[upsert("delete", "west", None)])
        .unwrap();
    let order4 = order(4, "west");
    runner
        .feed("orders", std::slice::from_ref(&order4))
        .unwrap();
    assert_eq!(
        runner.outputs()["output"].last().unwrap(),
        &expected_miss(&order4)
    );

    // Watermark 12999 expires east (2000 + 10000 = 12000) but not south
    // (3000 + 10000 = 13000).
    runner.advance_watermark(12999).unwrap();
    let snapshot = runner.state_snapshot();
    assert_eq!(
        operator_list(&snapshot, state_id, "entries"),
        vec![json!({"key": ["south"], "row": south, "time": 3000})]
    );
    let order5 = order(5, "east");
    let order6 = order(6, "south");
    runner
        .feed("orders", std::slice::from_ref(&order5))
        .unwrap();
    runner
        .feed("orders", std::slice::from_ref(&order6))
        .unwrap();
    assert_eq!(
        runner.outputs()["output"][runner.outputs()["output"].len() - 2],
        expected_miss(&order5)
    );
    assert_eq!(
        runner.outputs()["output"].last().unwrap(),
        &expected_hit(&order6, &south)
    );

    // Exactly at the TTL instant the entry is still live; one tick later it is
    // gone from state and lookups miss.
    runner.advance_watermark(13000).unwrap();
    assert_eq!(
        operator_list(&runner.state_snapshot(), state_id, "entries"),
        vec![json!({"key": ["south"], "row": south, "time": 3000})]
    );
    let order7 = order(7, "south");
    runner
        .feed("orders", std::slice::from_ref(&order7))
        .unwrap();
    assert_eq!(
        runner.outputs()["output"].last().unwrap(),
        &expected_hit(&order7, &south)
    );
    runner.advance_watermark(13001).unwrap();
    let snapshot = runner.state_snapshot();
    assert!(operator_list(&snapshot, state_id, "entries").is_empty());
    assert!(
        snapshot["operatorLists"]
            .as_array()
            .unwrap()
            .iter()
            .all(|entry| entry["stateId"] != state_id)
    );
    let order8 = order(8, "south");
    runner
        .feed("orders", std::slice::from_ref(&order8))
        .unwrap();
    assert_eq!(
        runner.outputs()["output"].last().unwrap(),
        &expected_miss(&order8)
    );
    assert_eq!(
        runner.outputs()["output"],
        vec![
            expected_hit(&order1, &east),
            expected_miss(&order2),
            expected_hit(&order3, &east2),
            expected_miss(&order4),
            expected_miss(&order5),
            expected_hit(&order6, &south),
            expected_hit(&order7, &south),
            expected_miss(&order8),
        ]
    );
    runner
}

#[test]
fn lookup_join_applies_upserts_deletes_ttl_and_cleans_state() {
    let plan = compile(&lookup_join_plan()).unwrap();
    let first = run_lookup_ttl_scenario(&plan);
    let second = run_lookup_ttl_scenario(&plan);
    assert_eq!(first.outputs(), second.outputs());
    assert_eq!(first.state_snapshot(), second.state_snapshot());
    assert_eq!(first.state_digest(), second.state_digest());
    assert_eq!(first.outputs()["output"].len(), 8);
}

fn lookup_retract_plan() -> Value {
    json!({
        "taskId": "orders-regions-retract",
        "nodes": [
            {"id": "orders", "operator": {"id": "flowra.change-input", "version": 1}, "config": {"mode": "append"}},
            {"id": "regions", "operator": {"id": "flowra.change-input", "version": 1}, "config": {"mode": "retract", "key": ["id"]}},
            {"id": "join", "operator": {"id": "flowra.lookup-join", "version": 1}, "config": {
                "leftInput": "orders",
                "rightInput": "regions",
                "leftKey": ["region"],
                "rightKey": ["id"],
                "leftFields": ["order_id"],
                "rightFields": ["name"]
            }},
            {"id": "output", "operator": {"id": "flowra.append-sink", "version": 1}}
        ],
        "edges": [
            {"from": "orders", "to": "join"},
            {"from": "regions", "to": "join"},
            {"from": "join", "to": "output"}
        ]
    })
}

#[test]
fn lookup_join_skip_miss_retracts_and_projects() {
    let plan = compile(&lookup_retract_plan()).unwrap();
    let state_id = "orders-regions-retract/join";
    let mut runner = ReferenceRunner::new(&plan).unwrap();
    let east = json!({"id": "east", "name": "East"});
    let east2 = json!({"id": "east", "name": "East-2"});
    let west = json!({"id": "west", "name": "West"});
    let west2 = json!({"id": "west-2", "name": "West moved"});
    runner
        .feed(
            "regions",
            &[
                change(None, Some(east.clone())),
                change(None, Some(west.clone())),
                change(Some(east.clone()), Some(east2.clone())),
            ],
        )
        .unwrap();
    let order = |id: i64, region: &str| json!({"order_id": id, "region": region});
    let order1 = order(1, "east");
    let order2 = order(2, "north");
    runner
        .feed("orders", std::slice::from_ref(&order1))
        .unwrap();
    runner
        .feed("orders", std::slice::from_ref(&order2))
        .unwrap();
    // The default onMiss policy is skip: north produced no row.
    assert_eq!(
        runner.outputs()["output"],
        vec![json!({"main": {"order_id": 1}, "lookup": {"name": "East-2"}})]
    );

    // Retract delete withdraws east; later main rows miss, the earlier output
    // is not retracted or rewritten.
    runner
        .feed("regions", &[change(Some(east2.clone()), None)])
        .unwrap();
    let order3 = order(3, "east");
    runner
        .feed("orders", std::slice::from_ref(&order3))
        .unwrap();
    assert_eq!(runner.outputs()["output"].len(), 1);

    // A retracting update may change the key: the old key is removed and the
    // new key is inserted in the same change record.
    runner
        .feed(
            "regions",
            &[change(Some(west.clone()), Some(west2.clone()))],
        )
        .unwrap();
    let order4 = order(4, "west");
    let order5 = order(5, "west-2");
    runner
        .feed("orders", std::slice::from_ref(&order4))
        .unwrap();
    runner
        .feed("orders", std::slice::from_ref(&order5))
        .unwrap();
    assert_eq!(
        runner.outputs()["output"],
        vec![
            json!({"main": {"order_id": 1}, "lookup": {"name": "East-2"}}),
            json!({"main": {"order_id": 5}, "lookup": {"name": "West moved"}}),
        ]
    );
    // Without TTL the entries carry no time field and only the live key remains.
    let snapshot = runner.state_snapshot();
    assert_eq!(
        operator_list(&snapshot, state_id, "entries"),
        vec![json!({"key": ["west-2"], "row": west2})]
    );

    // Invalid retract records are visible errors and do not mutate state.
    let before = runner.state_digest();
    for bad in [
        change(None, Some(json!({"name": "No key"}))),
        change(Some(json!({"name": "No key"})), None),
        json!({"before": null, "after": {"id": "x", "name": "X"}, "extra": 1}),
    ] {
        let error = runner
            .feed("regions", std::slice::from_ref(&bad))
            .unwrap_err();
        assert_eq!(error.code, "invalid_record", "{bad}");
        assert_eq!(runner.state_digest(), before, "{bad}");
    }

    // A lookup row that lacks a projected field fails explicitly when a main
    // row matches it rather than silently omitting the column.
    runner
        .feed(
            "regions",
            &[change(
                Some(west2.clone()),
                Some(json!({"id": "west-2", "updatedAt": 1})),
            )],
        )
        .unwrap();
    let error = runner.feed("orders", &[order(6, "west-2")]).unwrap_err();
    assert_eq!(error.code, "invalid_record");
    assert!(error.message.contains("projected field 'name'"));
    assert_eq!(runner.outputs()["output"].len(), 2);
}

#[test]
fn lookup_join_snapshot_restore_and_invalid_records() {
    let plan = compile(&lookup_join_plan()).unwrap();
    let east = json!({"id": "east", "name": "East", "updatedAt": 1000});
    let east2 = json!({"id": "east", "name": "East-2", "updatedAt": 4000});
    let insert = json!({"op": "insert", "key": {"id": "east"}, "after": east});
    let update = json!({"op": "update", "key": {"id": "east"}, "after": east2});
    let order1 = json!({"order_id": 1, "region": "east"});
    let order2 = json!({"order_id": 2, "region": "east"});
    let order3 = json!({"order_id": 3, "region": "east"});

    let mut uninterrupted = ReferenceRunner::new(&plan).unwrap();
    uninterrupted
        .feed("regions", std::slice::from_ref(&insert))
        .unwrap();
    uninterrupted
        .feed("orders", std::slice::from_ref(&order1))
        .unwrap();
    assert_eq!(uninterrupted.outputs()["output"].len(), 1);
    let snapshot = uninterrupted.state_snapshot();
    let mut restored = ReferenceRunner::restore(&plan, &snapshot).unwrap();
    assert_eq!(restored.state_snapshot(), snapshot);
    assert!(restored.outputs().is_empty());

    for runner in [&mut uninterrupted, &mut restored] {
        runner.advance_watermark(5000).unwrap();
        runner
            .feed("regions", std::slice::from_ref(&update))
            .unwrap();
        runner
            .feed("orders", std::slice::from_ref(&order2))
            .unwrap();
        // east expires at 4000 + 10000 = 14000.
        runner.advance_watermark(14001).unwrap();
        runner
            .feed("orders", std::slice::from_ref(&order3))
            .unwrap();
        runner.advance_watermark(15000).unwrap();
    }
    assert_eq!(restored.outputs()["output"].len(), 2);
    assert_eq!(
        restored.outputs()["output"],
        vec![
            json!({"main": order2, "lookup": east2}),
            json!({"main": order3, "lookup": null}),
        ]
    );
    assert_eq!(
        restored.outputs()["output"],
        uninterrupted.outputs()["output"][1..]
    );
    assert_eq!(restored.state_snapshot(), uninterrupted.state_snapshot());
    assert_eq!(restored.state_digest(), uninterrupted.state_digest());

    // Invalid lookup changes are rejected before any state mutation.
    let mut bad = ReferenceRunner::new(&plan).unwrap();
    let before = bad.state_digest();
    for record in [
        json!({"op": "delete", "key": {"code": "east"}}),
        json!({"op": "update", "key": {"id": "east"}, "after": {"id": "east-2", "name": "X", "updatedAt": 2000}}),
        json!({"op": "insert", "key": {"id": "east"}, "after": {"id": "east", "name": "X"}}),
    ] {
        let error = bad
            .feed("regions", std::slice::from_ref(&record))
            .unwrap_err();
        assert_eq!(error.code, "invalid_record", "{record}");
        assert_eq!(bad.state_digest(), before, "{record}");
        assert!(bad.outputs().is_empty());
    }
    let error = bad.feed("orders", &[json!({"order_id": 9})]).unwrap_err();
    assert_eq!(error.code, "invalid_record");
    assert_eq!(bad.state_digest(), before);
}

fn feed_both(left: &mut ReferenceRunner, right: &mut ReferenceRunner, node: &str, record: &Value) {
    left.feed(node, std::slice::from_ref(record)).unwrap();
    right.feed(node, std::slice::from_ref(record)).unwrap();
    assert_eq!(left.outputs(), right.outputs());
    assert_eq!(left.late(), right.late());
    assert_eq!(left.state_snapshot(), right.state_snapshot());
    assert_eq!(left.state_digest(), right.state_digest());
}

fn watermark_both(left: &mut ReferenceRunner, right: &mut ReferenceRunner, watermark: i64) {
    left.advance_watermark(watermark).unwrap();
    right.advance_watermark(watermark).unwrap();
    assert_eq!(left.outputs(), right.outputs());
    assert_eq!(left.late(), right.late());
    assert_eq!(left.state_snapshot(), right.state_snapshot());
    assert_eq!(left.state_digest(), right.state_digest());
}

#[test]
fn sql_joins_lower_to_identical_graphs_and_match_record_by_record() {
    // Interval join SQL lowers to the exact same compiled plan as the graph.
    let interval_sql = json!({
        "taskId": "orders-shipments-interval",
        "sql": "SELECT * FROM orders o JOIN shipments s ON o.order_id = s.order_id AND o.region = s.region AND s.ts BETWEEN o.ts - 60000 AND o.ts + 60000 ALLOWED LATENESS 5000;"
    });
    let sql_plan = compile(&interval_sql).unwrap();
    let graph_plan = compile(&interval_join_plan()).unwrap();
    assert_eq!(sql_plan, graph_plan);
    assert_eq!(sql_plan.digest, graph_plan.digest);
    assert_eq!(sql_plan.state_identity, graph_plan.state_identity);

    let mut sql_runner = ReferenceRunner::new(&sql_plan).unwrap();
    let mut graph_runner = ReferenceRunner::new(&graph_plan).unwrap();
    for record in [
        interval_row(1, "east", 100000, "r1"),
        interval_row(1, "east", 160000, "r2"),
        interval_row(1, "east", 160001, "r3"),
        interval_row(1, "west", 100000, "r4"),
    ] {
        feed_both(&mut sql_runner, &mut graph_runner, "shipments", &record);
    }
    for record in [
        interval_row(1, "east", 100000, "l1"),
        interval_row(2, "east", 140000, "l2"),
    ] {
        feed_both(&mut sql_runner, &mut graph_runner, "orders", &record);
    }
    watermark_both(&mut sql_runner, &mut graph_runner, 200000);
    feed_both(
        &mut sql_runner,
        &mut graph_runner,
        "orders",
        &interval_row(1, "east", 100000, "late"),
    );
    feed_both(
        &mut sql_runner,
        &mut graph_runner,
        "shipments",
        &interval_row(2, "east", 200000, "r5"),
    );
    watermark_both(&mut sql_runner, &mut graph_runner, 425002);
    assert_eq!(sql_runner.outputs(), graph_runner.outputs());
    assert_eq!(sql_runner.outputs()["output"].len(), 3);
    assert_eq!(sql_runner.late()["join"].len(), 1);
    assert_eq!(sql_runner.state_digest(), graph_runner.state_digest());

    // Lookup join SQL with projection, LEFT JOIN miss policy and TTL.
    let lookup_sql = json!({
        "taskId": "orders-regions-lookup",
        "sql": "SELECT o.*, c.name FROM orders o LEFT JOIN LOOKUP UPSERT regions c ON o.region = c.id TTL 10000 TIME updatedAt"
    });
    let lookup_plan = compile(&lookup_sql).unwrap();
    let lookup_graph = compile(&json!({
        "taskId": "orders-regions-lookup",
        "nodes": [
            {"id": "orders", "operator": {"id": "flowra.change-input", "version": 1}, "config": {"mode": "append"}},
            {"id": "regions", "operator": {"id": "flowra.change-input", "version": 1}, "config": {"mode": "upsert", "key": ["id"]}},
            {"id": "join", "operator": {"id": "flowra.lookup-join", "version": 1}, "config": {
                "leftInput": "orders",
                "rightInput": "regions",
                "leftKey": ["region"],
                "rightKey": ["id"],
                "onMiss": "null",
                "rightTime": "updatedAt",
                "ttlMs": 10000,
                "rightFields": ["name"]
            }},
            {"id": "output", "operator": {"id": "flowra.append-sink", "version": 1}}
        ],
        "edges": [
            {"from": "orders", "to": "join"},
            {"from": "regions", "to": "join"},
            {"from": "join", "to": "output"}
        ]
    }))
    .unwrap();
    assert_eq!(lookup_plan, lookup_graph);

    let mut sql_runner = ReferenceRunner::new(&lookup_plan).unwrap();
    let mut graph_runner = ReferenceRunner::new(&lookup_graph).unwrap();
    let east = json!({"id": "east", "name": "East", "updatedAt": 1000});
    let east2 = json!({"id": "east", "name": "East-2", "updatedAt": 4000});
    for record in [
        json!({"op": "insert", "key": {"id": "east"}, "after": east}),
        json!({"op": "insert", "key": {"id": "east"}, "after": east2}),
    ] {
        feed_both(&mut sql_runner, &mut graph_runner, "regions", &record);
    }
    feed_both(
        &mut sql_runner,
        &mut graph_runner,
        "orders",
        &json!({"order_id": 1, "region": "east"}),
    );
    feed_both(
        &mut sql_runner,
        &mut graph_runner,
        "orders",
        &json!({"order_id": 2, "region": "north"}),
    );
    feed_both(
        &mut sql_runner,
        &mut graph_runner,
        "regions",
        &json!({"op": "delete", "key": {"id": "east"}}),
    );
    feed_both(
        &mut sql_runner,
        &mut graph_runner,
        "orders",
        &json!({"order_id": 3, "region": "east"}),
    );
    watermark_both(&mut sql_runner, &mut graph_runner, 15000);
    assert_eq!(
        sql_runner.outputs()["output"],
        vec![
            json!({"main": {"order_id": 1, "region": "east"}, "lookup": {"name": "East-2"}}),
            json!({"main": {"order_id": 2, "region": "north"}, "lookup": null}),
            json!({"main": {"order_id": 3, "region": "east"}, "lookup": null}),
        ]
    );
    assert_eq!(sql_runner.outputs(), graph_runner.outputs());

    // Lookup SQL variants lower to their documented graphs.
    let variants: Vec<(Value, Value)> = vec![
        (
            json!({"taskId":"alias-form","sql":"SELECT * FROM orders o JOIN regions c AS LOOKUP ON o.region = c.id"}),
            json!({
                "taskId": "alias-form",
                "nodes": [
                    {"id": "orders", "operator": {"id": "flowra.change-input", "version": 1}, "config": {"mode": "append"}},
                    {"id": "regions", "operator": {"id": "flowra.change-input", "version": 1}, "config": {"mode": "upsert", "key": ["id"]}},
                    {"id": "join", "operator": {"id": "flowra.lookup-join", "version": 1}, "config": {
                        "leftInput": "orders", "rightInput": "regions", "leftKey": ["region"], "rightKey": ["id"], "onMiss": "skip"
                    }},
                    {"id": "output", "operator": {"id": "flowra.append-sink", "version": 1}}
                ],
                "edges": [
                    {"from": "orders", "to": "join"},
                    {"from": "regions", "to": "join"},
                    {"from": "join", "to": "output"}
                ]
            }),
        ),
        (
            json!({"taskId":"retract-form","sql":"SELECT o.order_id, c.name FROM orders o JOIN LOOKUP RETRACT regions c ON c.id = o.region TTL 5000 TIME updatedAt"}),
            json!({
                "taskId": "retract-form",
                "nodes": [
                    {"id": "orders", "operator": {"id": "flowra.change-input", "version": 1}, "config": {"mode": "append"}},
                    {"id": "regions", "operator": {"id": "flowra.change-input", "version": 1}, "config": {"mode": "retract", "key": ["id"]}},
                    {"id": "join", "operator": {"id": "flowra.lookup-join", "version": 1}, "config": {
                        "leftInput": "orders", "rightInput": "regions", "leftKey": ["region"], "rightKey": ["id"], "onMiss": "skip",
                        "rightTime": "updatedAt", "ttlMs": 5000, "leftFields": ["order_id"], "rightFields": ["name"]
                    }},
                    {"id": "output", "operator": {"id": "flowra.append-sink", "version": 1}}
                ],
                "edges": [
                    {"from": "orders", "to": "join"},
                    {"from": "regions", "to": "join"},
                    {"from": "join", "to": "output"}
                ]
            }),
        ),
        (
            json!({"taskId":"as-upsert-form","sql":"SELECT o.*, c.* FROM orders o JOIN regions c AS UPSERT ON o.region = c.id"}),
            json!({
                "taskId": "as-upsert-form",
                "nodes": [
                    {"id": "orders", "operator": {"id": "flowra.change-input", "version": 1}, "config": {"mode": "append"}},
                    {"id": "regions", "operator": {"id": "flowra.change-input", "version": 1}, "config": {"mode": "upsert", "key": ["id"]}},
                    {"id": "join", "operator": {"id": "flowra.lookup-join", "version": 1}, "config": {
                        "leftInput": "orders", "rightInput": "regions", "leftKey": ["region"], "rightKey": ["id"], "onMiss": "skip"
                    }},
                    {"id": "output", "operator": {"id": "flowra.append-sink", "version": 1}}
                ],
                "edges": [
                    {"from": "orders", "to": "join"},
                    {"from": "regions", "to": "join"},
                    {"from": "join", "to": "output"}
                ]
            }),
        ),
    ];
    for (sql, graph) in variants {
        assert_eq!(compile(&sql).unwrap(), compile(&graph).unwrap(), "{sql}");
    }
}

#[test]
fn sql_join_errors_are_explicit_and_never_panic() {
    let error = |sql: &str| compile(&json!({"taskId": "bad-sql", "sql": sql})).unwrap_err();
    let cases: Vec<(&str, &str, &str)> = vec![
        (
            "SELECT * FROM orders o JOIN shipments s ON o.order_id = s.order_id",
            "unsupported_sql",
            "BETWEEN",
        ),
        (
            "SELECT * FROM orders o JOIN shipments s ON o.region = s.region AND s.ts BETWEEN o.ts - 60000 AND o.ts + 30000",
            "invalid_config",
            "symmetric",
        ),
        (
            "SELECT * FROM orders o JOIN shipments s ON o.region = s.region AND s.ts BETWEEN o.ts + 60000 AND o.ts - 60000",
            "invalid_config",
            "symmetric",
        ),
        (
            "SELECT * FROM orders o JOIN shipments s ON o.region = s.region AND s.ts BETWEEN o.ts - 60000 AND o.ts + -60000",
            "unsupported_sql",
            "expected interval offset",
        ),
        (
            "SELECT * FROM orders o JOIN shipments s ON o.region = s.region AND s.ts BETWEEN o.ts - 86400001 AND o.ts + 86400001",
            "invalid_config",
            "interval bound must be between 0 and 86400000",
        ),
        (
            "SELECT * FROM orders o JOIN shipments s ON o.region = s.region AND s.ts BETWEEN o.ts - 10 AND o.ts + 10 ALLOWED LATENESS 86400001",
            "invalid_config",
            "allowedLatenessMs must be between 0 and 86400000",
        ),
        (
            "SELECT * FROM orders o JOIN shipments s ON o.region = s.region AND s.ts BETWEEN o.ts - 10 AND o.ts + 10 ALLOWED LATENESS -1",
            "unsupported_sql",
            "expected allowed lateness in milliseconds",
        ),
        (
            "SELECT * FROM orders o JOIN shipments s ON s.ts BETWEEN o.ts - 10 AND o.ts + 10",
            "unsupported_sql",
            "at least one equality key",
        ),
        (
            "SELECT * FROM orders o JOIN shipments s ON o.order_id = o.region AND s.ts BETWEEN o.ts - 10 AND o.ts + 10",
            "invalid_config",
            "join equality must compare a column from the left table with a column from the right table",
        ),
        (
            "SELECT * FROM orders o JOIN shipments s ON o.order_id = s.order_id AND s.ts BETWEEN o.ts - 10 AND o.ts + 10 AND s.ts BETWEEN o.ts - 5 AND o.ts + 5",
            "invalid_config",
            "only one BETWEEN interval condition is allowed",
        ),
        (
            "SELECT o.* FROM orders o JOIN shipments s ON o.order_id = s.order_id AND s.ts BETWEEN o.ts - 10 AND o.ts + 10",
            "unsupported_sql",
            "interval join supports only SELECT *",
        ),
        (
            "SELECT * FROM orders o JOIN regions c AS LOOKUP ON o.region = c.id TTL 0 TIME updatedAt",
            "invalid_config",
            "ttlMs must be between 1 and 86400000",
        ),
        (
            "SELECT * FROM orders o JOIN regions c AS LOOKUP ON o.region = c.id TTL 86400001 TIME updatedAt",
            "invalid_config",
            "ttlMs must be between 1 and 86400000",
        ),
        (
            "SELECT * FROM orders o JOIN regions c AS LOOKUP ON o.region = c.id TTL 1000",
            "unsupported_sql",
            "expected keyword time",
        ),
        (
            "SELECT * FROM orders o JOIN regions c AS LOOKUP ON c.id = c.id",
            "invalid_config",
            "join equality must compare a column from the left table with a column from the right table",
        ),
        (
            "SELECT o.*, x.name FROM orders o JOIN regions c AS LOOKUP ON o.region = c.id",
            "unsupported_sql",
            "unknown table qualifier 'x'",
        ),
        (
            "SELECT o.* FROM orders o JOIN regions c AS LOOKUP ON o.region = c.id",
            "unsupported_sql",
            "at least one column from the lookup table",
        ),
        (
            "SELECT name FROM orders o JOIN regions c AS LOOKUP ON o.region = c.id",
            "unsupported_sql",
            "SELECT list must be",
        ),
        (
            "SELECT * FROM join o JOIN shipments s ON o.order_id = s.order_id AND s.ts BETWEEN o.ts - 1 AND o.ts + 1",
            "invalid_config",
            "collides with a lowered node id",
        ),
        (
            "SELECT * FROM orders o JOIN orders s ON o.order_id = s.order_id AND s.ts BETWEEN o.ts - 1 AND o.ts + 1",
            "invalid_config",
            "must be different",
        ),
        (
            "SELECT * FROM orders o JOIN shipments o ON o.order_id = s.order_id AND s.ts BETWEEN o.ts - 1 AND o.ts + 1",
            "invalid_config",
            "aliases must differ",
        ),
        (
            "SELECT * FROM orders o JOIN regions c ON o.region = c.id",
            "unsupported_sql",
            "BETWEEN",
        ),
        (
            "SELECT g, SUM(v) FROM t",
            "unsupported_sql",
            "expected keyword group",
        ),
        (
            "SELECT * FROM orders o JOIN shipments s ON o.order_id = s.order_id AND s.ts BETWEEN o.ts - 10 AND o.ts + 10; SELECT 1",
            "unsupported_sql",
            "unexpected ';'",
        ),
        (
            "SELECT * FROM orders o JOIN shipments s ON o.order_id = s.order_id AND s.ts BETWEEN o.ts - 10 AND o.ts + 10 -- comment",
            "unsupported_sql",
            "unexpected '-'",
        ),
        (
            "SELECT * FROM orders o JOIN shipments s ON o.order_id = s.order_id AND s.ts BETWEEN o.ts - 10 AND o.ts + 10; -- 中文",
            "unsupported_sql",
            "",
        ),
        (
            "SELECT * FROM orders o JOIN shipments s ON o.order_id = s.order_id AND s.ts BETWEEN o.ts - 10 AND o.ts + 10 ALLOWED LATENESS 10 EXTRA",
            "unsupported_sql",
            "ALLOWED LATENESS must be the last clause",
        ),
        (
            "SELECT * FROM orders o LEFT JOIN shipments s ON o.order_id = s.order_id AND s.ts BETWEEN o.ts - 10 AND o.ts + 10",
            "unsupported_sql",
            "LEFT JOIN is supported only for LOOKUP joins",
        ),
    ];
    for (sql, code, needle) in cases {
        let error = error(sql);
        assert_eq!(error.code, code, "{sql}: {error:?}");
        assert_eq!(error.path, "/sql", "{sql}: {error:?}");
        assert!(
            error.message.contains(needle),
            "{sql}: message {:?} should contain {needle:?}",
            error.message
        );
    }

    // `sqlKey` cannot be combined with JOIN statements.
    let error = compile(&json!({
        "taskId": "bad-sql",
        "sqlKey": "id",
        "sql": "SELECT * FROM orders o JOIN LOOKUP regions c ON o.region = c.id"
    }))
    .unwrap_err();
    assert_eq!(error.code, "unsupported_change_mode");
    assert_eq!(error.path, "/sqlKey");
    assert!(error.message.contains("JOIN"));

    // A malformed sqlKey is rejected at its own pointer.
    let error = compile(&json!({
        "taskId": "bad-sql",
        "sqlKey": "not a column",
        "sql": "SELECT region, SUM(amount) FROM orders GROUP BY region"
    }))
    .unwrap_err();
    assert_eq!(error.code, "invalid_config");
    assert_eq!(error.path, "/sqlKey");
}

#[test]
fn sql_retract_lookup_join_matches_graph_across_retractions_and_ttl() {
    let sql = json!({
        "taskId": "orders-regions-retract-sql",
        "sql": "SELECT o.order_id, c.name FROM orders o JOIN LOOKUP RETRACT regions c ON o.region = c.id TTL 5000 TIME updatedAt"
    });
    let graph = json!({
        "taskId": "orders-regions-retract-sql",
        "nodes": [
            {"id": "orders", "operator": {"id": "flowra.change-input", "version": 1}, "config": {"mode": "append"}},
            {"id": "regions", "operator": {"id": "flowra.change-input", "version": 1}, "config": {"mode": "retract", "key": ["id"]}},
            {"id": "join", "operator": {"id": "flowra.lookup-join", "version": 1}, "config": {
                "leftInput": "orders",
                "rightInput": "regions",
                "leftKey": ["region"],
                "rightKey": ["id"],
                "onMiss": "skip",
                "rightTime": "updatedAt",
                "ttlMs": 5000,
                "leftFields": ["order_id"],
                "rightFields": ["name"]
            }},
            {"id": "output", "operator": {"id": "flowra.append-sink", "version": 1}}
        ],
        "edges": [
            {"from": "orders", "to": "join"},
            {"from": "regions", "to": "join"},
            {"from": "join", "to": "output"}
        ]
    });
    let sql_plan = compile(&sql).unwrap();
    let graph_plan = compile(&graph).unwrap();
    assert_eq!(sql_plan, graph_plan);
    let mut sql_runner = ReferenceRunner::new(&sql_plan).unwrap();
    let mut graph_runner = ReferenceRunner::new(&graph_plan).unwrap();

    let east = json!({"id": "east", "name": "East", "updatedAt": 1000});
    let east2 = json!({"id": "east", "name": "East-2", "updatedAt": 2000});
    let west = json!({"id": "west", "name": "West", "updatedAt": 1000});
    let west2 = json!({"id": "west-2", "name": "West moved", "updatedAt": 3000});
    for record in [
        change(None, Some(east.clone())),
        change(None, Some(west.clone())),
        change(Some(east.clone()), Some(east2.clone())),
    ] {
        feed_both(&mut sql_runner, &mut graph_runner, "regions", &record);
    }
    let order = |id: i64, region: &str| json!({"order_id": id, "region": region});
    for record in [order(1, "east"), order(2, "north")] {
        feed_both(&mut sql_runner, &mut graph_runner, "orders", &record);
    }
    assert_eq!(
        sql_runner.outputs()["output"],
        vec![json!({"main": {"order_id": 1}, "lookup": {"name": "East-2"}})]
    );
    // Retract delete: later main rows miss and the old output is unchanged.
    feed_both(
        &mut sql_runner,
        &mut graph_runner,
        "regions",
        &change(Some(east2), None),
    );
    feed_both(
        &mut sql_runner,
        &mut graph_runner,
        "orders",
        &order(3, "east"),
    );
    // Retract key change: old key misses, new key hits.
    feed_both(
        &mut sql_runner,
        &mut graph_runner,
        "regions",
        &change(Some(west), Some(west2)),
    );
    feed_both(
        &mut sql_runner,
        &mut graph_runner,
        "orders",
        &order(4, "west-2"),
    );
    // west-2 expires at 3000 + 5000 = 8000; still live at 8000, gone at 8001.
    watermark_both(&mut sql_runner, &mut graph_runner, 8000);
    feed_both(
        &mut sql_runner,
        &mut graph_runner,
        "orders",
        &order(5, "west-2"),
    );
    watermark_both(&mut sql_runner, &mut graph_runner, 8001);
    feed_both(
        &mut sql_runner,
        &mut graph_runner,
        "orders",
        &order(6, "west-2"),
    );
    assert_eq!(
        sql_runner.outputs()["output"],
        vec![
            json!({"main": {"order_id": 1}, "lookup": {"name": "East-2"}}),
            json!({"main": {"order_id": 4}, "lookup": {"name": "West moved"}}),
            json!({"main": {"order_id": 5}, "lookup": {"name": "West moved"}}),
        ]
    );
    assert_eq!(sql_runner.outputs(), graph_runner.outputs());
    assert_eq!(sql_runner.state_digest(), graph_runner.state_digest());
    assert!(
        operator_list(
            &sql_runner.state_snapshot(),
            "orders-regions-retract-sql/join",
            "entries"
        )
        .is_empty()
    );
}
