use super::key::canonical_key;
use super::*;
use crate::plugin::{PluginForm, PluginKind};
use serde_json::{Value, json};

const TRANSFORM_SCHEMA: &str = r#"{"fields":[
    {"key":"column","label":"输入字段","component":"column-select","required":true},
    {"key":"output","label":"输出字段","component":"text","default":"clean_name"}
]}"#;
const SOURCE_SCHEMA: &str = r#"{"fields":[
    {"key":"prefix","label":"前缀","component":"text","default":"row"},
    {"key":"count","label":"行数","component":"number","default":3}
]}"#;

struct FakePlugins;

impl PluginResolver for FakePlugins {
    fn resolve(&self, id: &str, version: &str) -> Result<ResolvedPlugin, PlanError> {
        match (id, version) {
            ("org.flowra.example.normalize", "0.1.0") => Ok(ResolvedPlugin {
                digest: "a".repeat(64),
                kind: PluginKind::Transform,
                form: PluginForm::parse(TRANSFORM_SCHEMA).unwrap(),
            }),
            ("org.flowra.example.synthetic", "0.1.0") => Ok(ResolvedPlugin {
                digest: "b".repeat(64),
                kind: PluginKind::Source,
                form: PluginForm::parse(SOURCE_SCHEMA).unwrap(),
            }),
            ("org.flowra.example.disabled", "0.1.0") => Err(PlanError::new(
                "plugin_disabled",
                "",
                "plugin version is disabled",
            )),
            _ => Err(PlanError::new(
                "plugin_not_found",
                "",
                "plugin version is not installed",
            )),
        }
    }
}

fn compile(value: &Value) -> Result<CompiledPlan, PlanError> {
    compile_request(value, &|_draft| Ok(None), &FakePlugins).map(|(_, plan)| plan)
}

fn error(value: &Value) -> PlanError {
    compile(value).unwrap_err()
}

fn plugin_node(id: &str, plugin: &str, version: &str, config: Value) -> Value {
    json!({"id": id, "plugin": {"id": plugin, "version": version}, "config": config})
}

fn builtin_node(id: &str, operator: &str, version: u8, config: Value) -> Value {
    json!({"id": id, "operator": {"id": operator, "version": version}, "config": config})
}

fn pipeline() -> Value {
    json!({
        "taskId": "orders-pipeline",
        "name": "订单同步管道",
        "nodes": [
            plugin_node("src", "org.flowra.example.synthetic", "0.1.0", json!({})),
            plugin_node("norm", "org.flowra.example.normalize", "0.1.0", json!({"column": "name"})),
            builtin_node("sum", "flowra.keyed-sum", 1, json!({"groupBy": ["region"], "value": "amount"})),
            builtin_node("encode", "flowra.changelog-encode", 1, json!({})),
            builtin_node("out", "flowra.append-sink", 1, json!({})),
        ],
        "edges": [
            {"from": "src", "to": "norm"},
            {"from": "norm", "to": "sum"},
            {"from": "sum", "to": "encode"},
            {"from": "encode", "to": "out"},
        ]
    })
}

#[test]
fn valid_plans_pin_plugins_normalize_config_and_report_change_modes() {
    let plan = compile(&pipeline()).unwrap();
    assert_eq!(plan.task_id, "orders-pipeline");
    assert_eq!(plan.name, "订单同步管道");
    assert_eq!(plan.digest.len(), 64);
    assert!(plan.digest.bytes().all(|byte| byte.is_ascii_hexdigit()));
    assert_eq!(plan.state_identity.len(), 64);
    assert_eq!(plan.state_identity_version, 1);
    assert_eq!(plan.state_schema_version, 1);
    assert_eq!(plan.state_encoding, "flowra-state@1");
    assert_eq!(plan.sharding, ShardingSpec::default_spec());
    assert_eq!(plan.scheduling.pool, "default");
    assert_eq!(plan.scheduling.priority, Priority::Normal);
    assert_eq!(plan.scheduling.algorithm, AlgorithmRef::default());
    assert!(
        plan.outputs.is_empty(),
        "the terminal sink produces no output"
    );

    // Nodes are stored in canonical ID order independent of request order.
    let ids: Vec<&str> = plan.nodes.iter().map(|node| node.id.as_str()).collect();
    assert_eq!(ids, ["encode", "norm", "out", "src", "sum"]);
    let node = |id: &str| plan.nodes.iter().find(|node| node.id == id).unwrap();
    let src = node("src");
    assert_eq!(src.kind, "plugin");
    assert_eq!(src.state_id, "orders-pipeline/src");
    assert_eq!(src.accepts, Vec::<ChangeMode>::new());
    assert_eq!(src.produces, Some(ChangeMode::Append));
    assert!(!src.stateful);
    assert_eq!(
        src.plugin,
        Some(PluginArtifact {
            id: "org.flowra.example.synthetic".into(),
            version: "0.1.0".into(),
            digest: "b".repeat(64),
        })
    );
    // Form defaults are materialized regardless of whether the caller passed them.
    assert_eq!(src.config, json!({"count": 3, "prefix": "row"}));
    assert_eq!(src.operator, None);

    let norm = node("norm");
    assert_eq!(norm.produces, Some(ChangeMode::Append));
    assert_eq!(norm.accepts, vec![ChangeMode::Append]);
    assert_eq!(
        norm.config,
        json!({"column": "name", "output": "clean_name"})
    );
    assert_eq!(norm.plugin.as_ref().unwrap().digest, "a".repeat(64));

    let sum = node("sum");
    assert_eq!(sum.kind, "builtin");
    assert_eq!(sum.plugin, None);
    assert_eq!(
        sum.operator,
        Some(BuiltinRef {
            id: "flowra.keyed-sum".into(),
            version: 1
        })
    );
    assert_eq!(sum.accepts, vec![ChangeMode::Append, ChangeMode::Retract]);
    assert_eq!(sum.produces, Some(ChangeMode::Retract));
    assert!(sum.stateful);
    let encode = node("encode");
    assert_eq!(
        encode.accepts,
        vec![ChangeMode::Upsert, ChangeMode::Retract]
    );
    assert_eq!(encode.produces, Some(ChangeMode::Append));
    assert!(!encode.stateful);
    let out = node("out");
    assert_eq!(out.accepts, vec![ChangeMode::Append]);
    assert_eq!(out.produces, None);
    assert_eq!(plan.input_mode("norm"), Some(ChangeMode::Append));
    assert_eq!(plan.input_mode("sum"), Some(ChangeMode::Append));
    assert_eq!(plan.input_mode("src"), None);

    assert_eq!(
        plan.edges,
        vec![
            PlanEdge {
                from: "encode".into(),
                to: "out".into()
            },
            PlanEdge {
                from: "norm".into(),
                to: "sum".into()
            },
            PlanEdge {
                from: "src".into(),
                to: "norm".into()
            },
            PlanEdge {
                from: "sum".into(),
                to: "encode".into()
            },
        ]
    );
    // Recompiling yields the identical document and digest.
    let again = compile(&pipeline()).unwrap();
    assert_eq!(
        serde_json::to_vec(&plan).unwrap(),
        serde_json::to_vec(&again).unwrap()
    );
    let rendered = serde_json::to_value(&plan).unwrap();
    assert_eq!(rendered["sharding"]["algorithm"], "flowra-keygroup");
    assert_eq!(rendered["sharding"]["keyGroups"], 128);
    assert_eq!(rendered["sharding"]["units"], 1);
    assert_eq!(rendered["scheduling"]["algorithm"]["version"], "1");
    assert!(rendered.get("publishedAtMs").is_none());
}

#[test]
fn layout_name_order_and_default_forms_do_not_change_identity_or_digest() {
    let base = compile(&pipeline()).unwrap();

    let mut reordered = pipeline();
    reordered["name"] = json!("另一个显示名称");
    reordered["nodes"].as_array_mut().unwrap().reverse();
    reordered["edges"].as_array_mut().unwrap().reverse();
    for (index, node) in reordered["nodes"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .enumerate()
    {
        node["position"] = json!({"x": 120.5 + index as f64 * 17.0, "y": -32.0});
    }
    // Explicit defaults and a scalar groupBy produce the same normalized plan.
    let nodes = reordered["nodes"].as_array_mut().unwrap();
    for node in nodes {
        if node["id"] == "src" {
            node["config"] = json!({"prefix": "row", "count": 3});
        }
        if node["id"] == "norm" {
            node["config"] = json!({"column": "name", "output": "clean_name"});
        }
        if node["id"] == "sum" {
            node["config"] = json!({"groupBy": "region", "value": "amount"});
        }
    }
    let moved = compile(&reordered).unwrap();
    assert_eq!(moved.digest, base.digest);
    assert_eq!(moved.state_identity, base.state_identity);
    assert_eq!(moved.name, "另一个显示名称");
    for (left, right) in base.nodes.iter().zip(&moved.nodes) {
        assert_eq!(left.state_id, right.state_id);
        assert_eq!(left.id, right.id);
    }

    // Semantic changes produce a different digest but keep the state identity
    // as long as the stable node set is unchanged.
    let mutations: [fn(&mut Value); 5] = [
        |value| value["nodes"][1]["config"]["column"] = json!("title"),
        |value| value["nodes"][2]["config"]["value"] = json!("total"),
        |value| value["scheduling"]["priority"] = json!("high"),
        |value| value["scheduling"]["algorithm"] = json!({"id": "spread", "version": "1"}),
        |value| value["sharding"] = json!({"keyGroups": 64, "units": 2}),
    ];
    for mutate in mutations {
        let mut changed = pipeline();
        mutate(&mut changed);
        let other = compile(&changed).unwrap();
        assert_ne!(other.digest, base.digest, "{changed}");
        assert_eq!(other.state_identity, base.state_identity);
    }
    // Removing a node and rewiring changes both digest and state identity.
    let mut resolved = pipeline();
    resolved["nodes"]
        .as_array_mut()
        .unwrap()
        .retain(|node| node["id"] != "norm");
    resolved["edges"] = json!([
        {"from": "src", "to": "sum"},
        {"from": "sum", "to": "encode"},
        {"from": "encode", "to": "out"}
    ]);
    let other = compile(&resolved).unwrap();
    assert_ne!(other.digest, base.digest);
    assert_ne!(other.state_identity, base.state_identity);
    assert!(other.nodes.iter().all(|node| node.id != "norm"));

    // A node rename changes the node set and therefore the state identity.
    let mut renamed = pipeline();
    renamed["nodes"][2]["id"] = json!("totals");
    renamed["edges"][1]["to"] = json!("totals");
    renamed["edges"][2]["from"] = json!("totals");
    let renamed = compile(&renamed).unwrap();
    assert_ne!(renamed.digest, base.digest);
    assert_ne!(renamed.state_identity, base.state_identity);
    assert!(
        renamed
            .nodes
            .iter()
            .any(|node| node.state_id == "orders-pipeline/totals")
    );

    // Plugin version and digest are part of the digest.
    let mut pinned = pipeline();
    pinned["nodes"][0]["plugin"]["digest"] = json!("b".repeat(64));
    assert_eq!(compile(&pinned).unwrap().digest, base.digest);
    pinned["nodes"][0]["plugin"]["digest"] = json!("c".repeat(64));
    let mismatch = error(&pinned);
    assert_eq!(mismatch.code, "plugin_digest_mismatch");
    assert_eq!(mismatch.path, "/nodes/0/plugin/digest");
}

#[test]
fn studio_drafts_compile_by_stable_node_id_and_layout_is_ignored() {
    let draft = json!({
        "name": "订单草稿",
        "scheduling": {
            "pool": "analytics",
            "placement": {"mode": "required", "workerIds": ["worker-a"], "labels": {"tier": "dev"}},
            "perUnit": {"slots": 1, "cpuMillis": 750, "memoryMiB": 512},
            "priority": "high",
            "algorithm": {"id": "spread", "version": "1"}
        },
        "nodes": [
            {
                "id": "source",
                "plugin": {"id": "org.flowra.example.synthetic", "version": "0.1.0"},
                "config": {"count": 5},
                "position": {"x": 10.0, "y": 20.0}
            },
            {
                "id": "clean",
                "plugin": {"id": "org.flowra.example.normalize", "version": "0.1.0"},
                "config": {"column": "name"}
            }
        ],
        "edges": [{"from": "source", "to": "clean"}]
    });
    let loader = |id: &str| Ok((id == "orders-draft").then(|| draft.clone()));
    let request = json!({"draftId": "orders-draft", "sharding": {"keyGroups": 32, "units": 2}});
    let (_, first) = compile_request(&request, &loader, &FakePlugins).unwrap();
    assert_eq!(first.task_id, "orders-draft");
    assert_eq!(first.name, "订单草稿");
    assert_eq!(first.scheduling.pool, "analytics");
    assert_eq!(first.scheduling.priority, Priority::High);
    assert_eq!(first.scheduling.algorithm.id, "spread");
    assert_eq!(first.sharding.key_groups, 32);
    assert_eq!(first.sharding.units, 2);
    assert_eq!(first.nodes[0].id, "clean");
    assert_eq!(
        first.nodes[0].config,
        json!({"column": "name", "output": "clean_name"})
    );
    assert_eq!(first.nodes[1].id, "source");
    assert_eq!(first.nodes[1].config, json!({"count": 5, "prefix": "row"}));
    assert_eq!(first.nodes[1].state_id, "orders-draft/source");
    assert_eq!(first.nodes[0].state_id, "orders-draft/clean");
    // The terminal transform is reported as an output in the compiled plan.
    assert_eq!(
        first.outputs,
        vec![PlanOutput {
            node: "clean".into(),
            mode: ChangeMode::Append
        }]
    );

    // Dragging the nodes on the canvas changes only layout data.
    let mut moved = draft.clone();
    moved["nodes"][0]["position"] = json!({"x": 640.25, "y": -120.0});
    moved["nodes"][1]["position"] = json!({"x": 0.0, "y": 999.0});
    let moved_loader = |id: &str| Ok((id == "orders-draft").then(|| moved.clone()));
    let (_, second) = compile_request(&request, &moved_loader, &FakePlugins).unwrap();
    assert_eq!(second.digest, first.digest);
    assert_eq!(second.state_identity, first.state_identity);
    assert_eq!(second.nodes[0].state_id, first.nodes[0].state_id);
    assert_eq!(second.nodes[1].state_id, first.nodes[1].state_id);

    // An explicit taskId overrides the draft id; both are validated.
    let (spec, named) = compile_request(
        &json!({"draftId": "orders-draft", "taskId": "orders-task"}),
        &loader,
        &FakePlugins,
    )
    .unwrap();
    assert_eq!(spec.task_id, "orders-task");
    assert_eq!(named.nodes[0].state_id, "orders-task/clean");
    assert_eq!(named.nodes[1].state_id, "orders-task/source");

    let loader = |_id: &str| Ok(None);
    let missing =
        compile_request(&json!({"draftId": "absent"}), &loader, &FakePlugins).unwrap_err();
    assert_eq!(missing.code, "draft_not_found");
    assert_eq!(missing.path, "/draftId");
    let bad = |_id: &str| Ok(Some(json!({"name": "broken"})));
    let invalid =
        compile_request(&json!({"draftId": "orders-draft"}), &bad, &FakePlugins).unwrap_err();
    assert_eq!(invalid.code, "invalid_draft_record");
    assert_eq!(invalid.path, "/draftId");

    // The draft's scheduling snapshot is part of the immutable version digest.
    let mut changed = draft.clone();
    changed["scheduling"]["priority"] = json!("critical");
    let changed_loader = |id: &str| Ok((id == "orders-draft").then(|| changed.clone()));
    let (_, third) = compile_request(&request, &changed_loader, &FakePlugins).unwrap();
    assert_ne!(third.digest, first.digest);

    for (field, value) in [
        ("nodes", json!([])),
        ("edges", json!([])),
        ("scheduling", json!({})),
        ("name", json!("override")),
    ] {
        let mut request = json!({"draftId": "orders-draft"});
        request[field] = value;
        let invalid = compile_request(&request, &loader, &FakePlugins).unwrap_err();
        assert_eq!(invalid.code, "invalid_plan");
        assert_eq!(invalid.path, format!("/{field}"));
    }
    // A draft whose stored scheduling is invalid is rejected, not repaired.
    let mut broken = draft.clone();
    broken["scheduling"]["algorithm"] = json!({"id": "balanced", "version": "9"});
    let broken_loader = |id: &str| Ok((id == "orders-draft").then(|| broken.clone()));
    let invalid = compile_request(&request, &broken_loader, &FakePlugins).unwrap_err();
    assert_eq!(invalid.code, "unsupported_algorithm");
    assert_eq!(invalid.path, "/scheduling/algorithm");
}

#[test]
fn invalid_graphs_are_rejected_with_pointer_paths() {
    let source = || builtin_node("src", "flowra.change-input", 1, json!({"mode": "append"}));
    let transform = || {
        plugin_node(
            "norm",
            "org.flowra.example.normalize",
            "0.1.0",
            json!({"column": "name"}),
        )
    };
    let plan = |nodes: Vec<Value>, edges: Vec<Value>| json!({"taskId": "t", "nodes": nodes, "edges": edges});

    let cases: Vec<(Value, &str, &str)> = vec![
        (plan(vec![], vec![]), "empty_plan", "/nodes"),
        (
            plan(vec![source(), source()], vec![]),
            "duplicate_node_id",
            "/nodes/1/id",
        ),
        (
            plan(
                vec![
                    json!({"id": "bad id", "operator": {"id": "flowra.change-input", "version": 1}}),
                ],
                vec![],
            ),
            "invalid_node_id",
            "/nodes/0/id",
        ),
        (
            plan(vec![json!({"id": "n", "config": {}})], vec![]),
            "invalid_node",
            "/nodes/0",
        ),
        (
            plan(
                vec![json!({
                    "id": "n",
                    "plugin": {"id": "org.flowra.example.normalize", "version": "0.1.0"},
                    "operator": {"id": "flowra.changelog-encode", "version": 1}
                })],
                vec![],
            ),
            "invalid_node",
            "/nodes/0",
        ),
        (
            plan(
                vec![
                    json!({"id": "n", "plugin": {"id": "org.flowra.example.normalize", "version": "0.1.0"}, "config": {}}),
                ],
                vec![],
            ),
            "required_field",
            "/nodes/0/config/column",
        ),
        (
            plan(
                vec![
                    json!({"id": "src", "plugin": {"id": "org.flowra.example.synthetic", "version": "0.1.0"}, "config": {"bogus": 1}}),
                ],
                vec![],
            ),
            "unknown_field",
            "/nodes/0/config/bogus",
        ),
        (
            plan(
                vec![
                    json!({"id": "src", "plugin": {"id": "org.flowra.example.missing", "version": "0.1.0"}}),
                ],
                vec![],
            ),
            "plugin_not_found",
            "/nodes/0/plugin",
        ),
        (
            plan(
                vec![
                    json!({"id": "src", "plugin": {"id": "org.flowra.example.disabled", "version": "0.1.0"}}),
                ],
                vec![],
            ),
            "plugin_disabled",
            "/nodes/0/plugin",
        ),
        (
            plan(
                vec![
                    json!({"id": "src", "plugin": {"id": "org.flowra.example.synthetic", "version": "0.1.0", "digest": "c".repeat(64)}}),
                ],
                vec![],
            ),
            "plugin_digest_mismatch",
            "/nodes/0/plugin/digest",
        ),
        (
            plan(vec![source()], vec![json!({"from": "ghost", "to": "src"})]),
            "unknown_node",
            "/edges/0/from",
        ),
        (
            plan(vec![source()], vec![json!({"from": "src", "to": "ghost"})]),
            "unknown_node",
            "/edges/0/to",
        ),
        (
            plan(vec![source()], vec![json!({"from": "src", "to": "src"})]),
            "cycle_detected",
            "/edges/0",
        ),
        (
            plan(
                vec![transform(), transform(), transform()]
                    .into_iter()
                    .enumerate()
                    .map(|(index, mut node)| {
                        node["id"] = json!(format!("n{index}"));
                        node
                    })
                    .collect(),
                vec![
                    json!({"from": "n0", "to": "n1"}),
                    json!({"from": "n1", "to": "n2"}),
                    json!({"from": "n2", "to": "n0"}),
                ],
            ),
            "cycle_detected",
            "/edges",
        ),
        (
            plan(vec![source(), transform()], vec![]),
            "missing_input",
            "/nodes/1",
        ),
        (
            plan(
                vec![
                    source(),
                    {
                        let mut second = source();
                        second["id"] = json!("src2");
                        second
                    },
                    transform(),
                ],
                vec![
                    json!({"from": "src", "to": "norm"}),
                    json!({"from": "src2", "to": "norm"}),
                ],
            ),
            "too_many_inputs",
            "/nodes/2",
        ),
        (
            plan(
                vec![source(), transform()],
                vec![
                    json!({"from": "src", "to": "norm"}),
                    json!({"from": "src", "to": "norm"}),
                ],
            ),
            "duplicate_edge",
            "/edges/1",
        ),
        (
            plan(
                vec![source(), transform()],
                vec![json!({"from": "norm", "to": "src"})],
            ),
            "invalid_edge",
            "/edges/0",
        ),
        (
            plan(
                vec![
                    source(),
                    builtin_node("sink1", "flowra.append-sink", 1, json!({})),
                    builtin_node("sink2", "flowra.append-sink", 1, json!({})),
                ],
                vec![
                    json!({"from": "src", "to": "sink1"}),
                    json!({"from": "sink1", "to": "sink2"}),
                ],
            ),
            "invalid_edge",
            "/edges/1",
        ),
        (
            plan(
                vec![builtin_node("n", "flowra.unknown", 1, json!({}))],
                vec![],
            ),
            "unknown_operator",
            "/nodes/0/operator/id",
        ),
        (
            plan(
                vec![json!({"id": "n", "operator": {"id": "flowra.change-input"}})],
                vec![],
            ),
            "unsupported_operator_version",
            "/nodes/0/operator/version",
        ),
        (
            plan(
                vec![builtin_node(
                    "n",
                    "flowra.change-input",
                    2,
                    json!({"mode": "append"}),
                )],
                vec![],
            ),
            "unsupported_operator_version",
            "/nodes/0/operator/version",
        ),
    ];
    for (value, code, path) in cases {
        let error = error(&value);
        assert_eq!(error.code, code, "{value}: {error:?}");
        assert_eq!(error.path, path, "{value}: {error:?}");
    }
    assert_eq!(
        plan(vec![transform()], vec![]).get("taskId"),
        Some(&json!("t"))
    );

    let too_many: Vec<Value> = (0..=MAX_PLAN_NODES)
        .map(|index| {
            builtin_node(
                &format!("n{index}"),
                "flowra.change-input",
                1,
                json!({"mode": "append"}),
            )
        })
        .collect();
    let error = error(&plan(too_many, vec![]));
    assert_eq!(error.code, "too_many_nodes");
    assert_eq!(error.path, "/nodes");
}

#[test]
fn operator_configuration_and_request_fields_are_strictly_validated() {
    let one = |node: Value| json!({"taskId": "t", "nodes": [node]});
    let input = |config: Value| one(builtin_node("src", "flowra.change-input", 1, config));
    let sum = |config: Value| one(builtin_node("sum", "flowra.keyed-sum", 1, config));
    let window = |config: Value| one(builtin_node("win", "flowra.tumbling-window", 1, config));

    let cases: Vec<(Value, &str, &str)> = vec![
        (
            input(json!({"mode": "stream"})),
            "unsupported_change_mode",
            "/nodes/0/config/mode",
        ),
        (
            input(json!({"mode": 1})),
            "invalid_type",
            "/nodes/0/config/mode",
        ),
        (input(json!({})), "required_field", "/nodes/0/config/mode"),
        (
            input(json!({"mode": "retract"})),
            "missing_key",
            "/nodes/0/config/key",
        ),
        (
            input(json!({"mode": "upsert", "key": []})),
            "missing_key",
            "/nodes/0/config/key",
        ),
        (
            input(json!({"mode": "append", "key": 5})),
            "invalid_type",
            "/nodes/0/config/key",
        ),
        (
            input(json!({"mode": "append", "extra": true})),
            "unknown_field",
            "/nodes/0/config/extra",
        ),
        (
            sum(json!({"value": "amount"})),
            "required_field",
            "/nodes/0/config/groupBy",
        ),
        (
            sum(json!({"groupBy": [], "value": "amount"})),
            "invalid_config",
            "/nodes/0/config/groupBy",
        ),
        (
            sum(json!({"groupBy": ["a", "a"], "value": "amount"})),
            "invalid_config",
            "/nodes/0/config/groupBy",
        ),
        (
            sum(json!({"groupBy": ["region"], "value": "region"})),
            "invalid_config",
            "/nodes/0/config/value",
        ),
        (
            sum(json!({"groupBy": ["region"], "value": 1})),
            "invalid_type",
            "/nodes/0/config/value",
        ),
        (
            sum(json!({"groupBy": "region", "value": "amount", "x": 1})),
            "unknown_field",
            "/nodes/0/config/x",
        ),
        (
            window(json!({"groupBy": ["region"], "value": "amount", "time": "ts", "sizeMs": 0})),
            "invalid_config",
            "/nodes/0/config/sizeMs",
        ),
        (
            window(
                json!({"groupBy": ["region"], "value": "amount", "time": "ts", "sizeMs": 1000.5}),
            ),
            "invalid_type",
            "/nodes/0/config/sizeMs",
        ),
        (
            window(
                json!({"groupBy": ["region"], "value": "amount", "time": "ts", "sizeMs": 60000, "allowedLatenessMs": -1}),
            ),
            "invalid_config",
            "/nodes/0/config/allowedLatenessMs",
        ),
        (
            window(
                json!({"groupBy": ["region"], "value": "amount", "time": "amount", "sizeMs": 60000}),
            ),
            "invalid_config",
            "/nodes/0/config/time",
        ),
        (
            one(builtin_node(
                "enc",
                "flowra.changelog-encode",
                1,
                json!({"unexpected": 1}),
            )),
            "unknown_field",
            "/nodes/0/config/unexpected",
        ),
        (
            one(
                json!({"id": "x", "operator": {"id": "flowra.append-sink", "version": 1}, "config": []}),
            ),
            "invalid_config",
            "/nodes/0/config",
        ),
    ];
    for (value, code, path) in cases {
        let error = error(&value);
        assert_eq!(error.code, code, "{value}: {error:?}");
        assert_eq!(error.path, path, "{value}: {error:?}");
    }

    // Request-level validation.
    let request_cases: Vec<(Value, &str, &str)> = vec![
        (json!([]), "invalid_input", "/"),
        (json!({"unknown": true}), "invalid_input", "/"),
        (json!({"nodes": []}), "required_field", "/taskId"),
        (json!({"taskId": "t"}), "required_field", "/nodes"),
        (
            json!({"taskId": "bad id", "nodes": []}),
            "invalid_task_id",
            "/taskId",
        ),
        (
            json!({"taskId": "t", "name": "   ", "nodes": []}),
            "invalid_name",
            "/name",
        ),
        (
            json!({"taskId": "t", "name": "x".repeat(121), "nodes": []}),
            "invalid_name",
            "/name",
        ),
        (
            json!({"taskId": "t", "stateSchemaVersion": 2, "nodes": []}),
            "unsupported_state_schema_version",
            "/stateSchemaVersion",
        ),
        (
            json!({"taskId": "t", "sharding": {"algorithm": "murmur"}, "nodes": []}),
            "unsupported_sharding_algorithm",
            "/sharding/algorithm",
        ),
        (
            json!({"taskId": "t", "sharding": {"version": 2}, "nodes": []}),
            "unsupported_sharding_version",
            "/sharding/version",
        ),
        (
            json!({"taskId": "t", "sharding": {"keyGroups": 0}, "nodes": []}),
            "invalid_sharding",
            "/sharding/keyGroups",
        ),
        (
            json!({"taskId": "t", "sharding": {"keyGroups": 2, "units": 3}, "nodes": []}),
            "invalid_sharding",
            "/sharding/units",
        ),
        (
            json!({"taskId": "t", "sharding": {"units": 0}, "nodes": []}),
            "invalid_sharding",
            "/sharding/units",
        ),
        (
            json!({"taskId": "t", "sharding": "many", "nodes": []}),
            "invalid_sharding",
            "/sharding",
        ),
        (
            json!({"taskId": "t", "scheduling": {"pool": "bad pool"}, "nodes": []}),
            "invalid_pool",
            "/scheduling/pool",
        ),
        (
            json!({"taskId": "t", "scheduling": {"placement": {"mode": "required", "workerIds": []}}, "nodes": []}),
            "invalid_placement",
            "/scheduling/placement",
        ),
        (
            json!({"taskId": "t", "scheduling": {"perUnit": {"slots": 0, "cpuMillis": 1, "memoryMiB": 1}}, "nodes": []}),
            "invalid_resources",
            "/scheduling/perUnit",
        ),
        (
            json!({"taskId": "t", "scheduling": {"algorithm": {"id": "spread"}}, "nodes": []}),
            "unsupported_algorithm",
            "/scheduling/algorithm",
        ),
        (
            json!({"taskId": "t", "scheduling": {"algorithm": {"id": "spread", "version": "9"}}, "nodes": []}),
            "unsupported_algorithm",
            "/scheduling/algorithm",
        ),
        (
            json!({"taskId": "t", "scheduling": {"bogus": 1}, "nodes": []}),
            "invalid_input",
            "/scheduling",
        ),
        (
            json!({"taskId": "t", "draftId": "d", "nodes": []}),
            "invalid_plan",
            "/nodes",
        ),
    ];
    for (value, code, path) in request_cases {
        let error = error(&value);
        assert_eq!(error.code, code, "{value}: {error:?}");
        assert_eq!(error.path, path, "{value}: {error:?}");
    }
}

#[test]
fn unsupported_change_modes_are_blocked_at_every_lossy_edge() {
    let change = |mode: &str| {
        builtin_node(
            "src",
            "flowra.change-input",
            1,
            json!({"mode": mode, "key": ["id"]}),
        )
    };
    let transform = plugin_node(
        "norm",
        "org.flowra.example.normalize",
        "0.1.0",
        json!({"column": "name"}),
    );
    let compile_nodes = |nodes: Vec<Value>, edges: Vec<Value>| {
        compile(&json!({"taskId": "t", "nodes": nodes, "edges": edges}))
    };

    // Retracting changes cannot enter an append-only plugin transform.
    let error = compile_nodes(
        vec![change("retract"), transform.clone()],
        vec![json!({"from": "src", "to": "norm"})],
    )
    .unwrap_err();
    assert_eq!(error.code, "unsupported_change_mode");
    assert_eq!(error.path, "/edges/0");
    assert!(error.message.contains("retract"));

    // Neither can they enter an append-only sink.
    let error = compile_nodes(
        vec![
            change("retract"),
            builtin_node("out", "flowra.append-sink", 1, json!({})),
        ],
        vec![json!({"from": "src", "to": "out"})],
    )
    .unwrap_err();
    assert_eq!(error.code, "unsupported_change_mode");
    assert_eq!(error.path, "/edges/0");
    assert!(error.message.contains("flowra.changelog-encode"));

    // Upsert streams lack before images for a retracting aggregate.
    let error = compile_nodes(
        vec![
            change("upsert"),
            builtin_node(
                "sum",
                "flowra.keyed-sum",
                1,
                json!({"groupBy": ["region"], "value": "amount"}),
            ),
        ],
        vec![json!({"from": "src", "to": "sum"})],
    )
    .unwrap_err();
    assert_eq!(error.code, "unsupported_change_mode");
    assert_eq!(error.path, "/edges/0");
    assert!(error.message.contains("upsert"));

    // Windows accept only append input; retracting input is rejected.
    let error = compile_nodes(
        vec![
            change("retract"),
            builtin_node(
                "win",
                "flowra.tumbling-window",
                1,
                json!({"groupBy": ["region"], "value": "amount", "time": "ts", "sizeMs": 1000}),
            ),
        ],
        vec![json!({"from": "src", "to": "win"})],
    )
    .unwrap_err();
    assert_eq!(error.code, "unsupported_change_mode");
    assert_eq!(error.path, "/edges/0");

    // The explicit changelog encoding preserves upsert semantics as append rows.
    let plan = compile_nodes(
        vec![
            change("upsert"),
            builtin_node("encode", "flowra.changelog-encode", 1, json!({})),
            builtin_node("out", "flowra.append-sink", 1, json!({})),
        ],
        vec![
            json!({"from": "src", "to": "encode"}),
            json!({"from": "encode", "to": "out"}),
        ],
    )
    .unwrap();
    assert_eq!(plan.input_mode("encode"), Some(ChangeMode::Upsert));
    assert_eq!(plan.outputs, vec![]);
    assert_eq!(plan.nodes[0].id, "encode");

    // Retracting aggregates are valid only when their retract output goes to
    // a consumer that accepts retractions or explicit encoding.
    let valid = compile_nodes(
        vec![
            change("retract"),
            builtin_node(
                "sum",
                "flowra.keyed-sum",
                1,
                json!({"groupBy": ["region"], "value": "amount"}),
            ),
            builtin_node("encode", "flowra.changelog-encode", 1, json!({})),
            builtin_node("out", "flowra.append-sink", 1, json!({})),
        ],
        vec![
            json!({"from": "src", "to": "sum"}),
            json!({"from": "sum", "to": "encode"}),
            json!({"from": "encode", "to": "out"}),
        ],
    )
    .unwrap();
    assert_eq!(valid.input_mode("sum"), Some(ChangeMode::Retract));
    assert_eq!(valid.input_mode("encode"), Some(ChangeMode::Retract));

    // Without the explicit encoder the same aggregate hits the append-only sink.
    let error = compile_nodes(
        vec![
            change("retract"),
            builtin_node(
                "sum",
                "flowra.keyed-sum",
                1,
                json!({"groupBy": ["region"], "value": "amount"}),
            ),
            builtin_node("out", "flowra.append-sink", 1, json!({})),
        ],
        vec![
            json!({"from": "src", "to": "sum"}),
            json!({"from": "sum", "to": "out"}),
        ],
    )
    .unwrap_err();
    assert_eq!(error.code, "unsupported_change_mode");
    assert_eq!(error.path, "/edges/1");

    // Error pointers refer to the offending edge in the caller's order.
    let error = compile_nodes(
        vec![
            change("retract"),
            builtin_node("out", "flowra.append-sink", 1, json!({})),
            builtin_node(
                "win",
                "flowra.tumbling-window",
                1,
                json!({"groupBy": ["region"], "value": "amount", "time": "ts", "sizeMs": 1000}),
            ),
        ],
        vec![
            json!({"from": "src", "to": "out"}),
            json!({"from": "src", "to": "win"}),
        ],
    )
    .unwrap_err();
    assert_eq!(error.code, "unsupported_change_mode");
    assert_eq!(error.path, "/edges/0");

    // Append-only streams through stateless plugins into keyed sums are valid.
    let plan = compile_nodes(
        vec![
            builtin_node("src", "flowra.change-input", 1, json!({"mode": "append"})),
            transform,
            builtin_node(
                "sum",
                "flowra.keyed-sum",
                1,
                json!({"groupBy": "region", "value": "amount"}),
            ),
            builtin_node("encode", "flowra.changelog-encode", 1, json!({})),
            builtin_node("out", "flowra.append-sink", 1, json!({})),
        ],
        vec![
            json!({"from": "src", "to": "norm"}),
            json!({"from": "norm", "to": "sum"}),
            json!({"from": "sum", "to": "encode"}),
            json!({"from": "encode", "to": "out"}),
        ],
    )
    .unwrap();
    assert_eq!(plan.outputs, vec![]);
    assert_eq!(plan.nodes.iter().filter(|node| node.stateful).count(), 1);
}

#[test]
fn shard_preview_is_deterministic_and_reports_precise_errors() {
    let keys = json!([1, "1", {"order_id": 10}, [1, 2], true, null, {"order_id": 11}]);
    let request = json!({"keys": keys, "sharding": {"keyGroups": 16, "units": 4}});
    let first = shard_preview(&request).unwrap();
    let second = shard_preview(&request).unwrap();
    assert_eq!(first, second);
    let sharding: ShardingSpec = serde_json::from_value(first["sharding"].clone()).unwrap();
    assert_eq!(sharding.algorithm, "flowra-keygroup");
    assert_eq!(sharding.version, 1);
    assert_eq!(sharding.key_groups, 16);
    assert_eq!(sharding.units, 4);
    let assignments = first["assignments"].as_array().unwrap();
    assert_eq!(assignments.len(), 7);
    for (index, item) in assignments.iter().enumerate() {
        assert_eq!(item["index"], json!(index));
        let key_group = item["keyGroup"].as_u64().unwrap() as u16;
        assert!(key_group < 16);
        assert_eq!(item["unit"], json!(sharding.unit_for_key_group(key_group)));
    }
    // Keys with distinct canonical encodings stay distinct jobs.
    assert_ne!(
        canonical_key(&json!("1")).unwrap(),
        canonical_key(&json!(1)).unwrap()
    );

    // Defaults: 128 key groups, one unit. More units only remap ownership.
    let default = shard_preview(&json!({"keys": [1, "1"]})).unwrap();
    assert_eq!(default["sharding"]["keyGroups"], 128);
    assert_eq!(default["sharding"]["units"], 1);
    assert_eq!(default["assignments"][0]["unit"], 0);
    let wider =
        shard_preview(&json!({"keys": [1, "1"], "sharding": {"keyGroups": 16, "units": 8}}))
            .unwrap();
    let narrower =
        shard_preview(&json!({"keys": [1, "1"], "sharding": {"keyGroups": 16, "units": 4}}))
            .unwrap();
    for (wide, narrow) in wider["assignments"]
        .as_array()
        .unwrap()
        .iter()
        .zip(narrower["assignments"].as_array().unwrap())
    {
        assert_eq!(wide["keyGroup"], narrow["keyGroup"]);
    }

    for (request, code, path) in [
        (json!({"keys": []}), "invalid_input", "/keys"),
        (json!({}), "invalid_input", "/"),
        (json!({"keys": [1, 1.5]}), "invalid_key", "/keys/1"),
        (json!({"keys": [1, "x", [1.2]]}), "invalid_key", "/keys/2"),
        (
            json!({"keys": [1], "sharding": {"algorithm": "other"}}),
            "unsupported_sharding_algorithm",
            "/sharding/algorithm",
        ),
        (
            json!({"keys": [1], "sharding": {"version": 2}}),
            "unsupported_sharding_version",
            "/sharding/version",
        ),
        (
            json!({"keys": [1], "sharding": {"keyGroups": 1, "units": 2}}),
            "invalid_sharding",
            "/sharding/units",
        ),
        (
            json!({"keys": [1], "sharding": {"keyGroups": 1025}}),
            "invalid_sharding",
            "/sharding/keyGroups",
        ),
    ] {
        let error = shard_preview(&request).unwrap_err();
        assert_eq!(error.code, code, "{request}: {error:?}");
        assert_eq!(error.path, path, "{request}: {error:?}");
    }
    let too_many: Vec<Value> = (0..=MAX_SHARD_KEYS).map(|index| json!(index)).collect();
    let error = shard_preview(&json!({"keys": too_many})).unwrap_err();
    assert_eq!(error.code, "invalid_input");
    assert_eq!(error.path, "/keys");
}

#[test]
fn builtin_catalog_and_planning_defaults_are_machine_readable() {
    let values = builtin_operator_values();
    let items = values.as_array().unwrap();
    assert_eq!(items.len(), 8);
    let sum = items
        .iter()
        .find(|item| item["id"] == "flowra.keyed-sum")
        .unwrap();
    assert_eq!(sum["version"], 1);
    assert_eq!(sum["resourceId"], "flowra.keyed-sum@1");
    assert_eq!(sum["accepts"], json!(["append", "retract"]));
    assert_eq!(sum["produces"], "retract");
    assert_eq!(sum["stateful"], true);
    assert_eq!(sum["inputs"], 1);
    let out = items
        .iter()
        .find(|item| item["id"] == "flowra.append-sink")
        .unwrap();
    assert_eq!(out["accepts"], json!(["append"]));
    assert_eq!(out["produces"], Value::Null);
    assert_eq!(
        operator_resource("flowra.tumbling-window@1").unwrap()["stateful"],
        true
    );
    assert!(operator_resource("flowra.tumbling-window@2").is_none());
    assert!(operator_resource("flowra.keyed-sum").is_none());
    let interval_join = items
        .iter()
        .find(|item| item["id"] == "flowra.interval-join")
        .unwrap();
    assert_eq!(interval_join["version"], 1);
    assert_eq!(interval_join["resourceId"], "flowra.interval-join@1");
    assert_eq!(interval_join["accepts"], json!(["append"]));
    assert_eq!(interval_join["produces"], "append");
    assert_eq!(interval_join["stateful"], true);
    assert_eq!(interval_join["inputs"], 2);
    let lookup_join = items
        .iter()
        .find(|item| item["id"] == "flowra.lookup-join")
        .unwrap();
    assert_eq!(lookup_join["version"], 1);
    assert_eq!(lookup_join["resourceId"], "flowra.lookup-join@1");
    assert_eq!(
        lookup_join["accepts"],
        json!(["append", "upsert", "retract"])
    );
    assert_eq!(lookup_join["produces"], "append");
    assert_eq!(lookup_join["stateful"], true);
    assert_eq!(lookup_join["inputs"], 2);

    let defaults = planning_defaults();
    assert_eq!(defaults["stateSchemaVersion"], 1);
    assert_eq!(defaults["stateEncoding"], "flowra-state@1");
    assert_eq!(defaults["sharding"]["keyGroups"], 128);
    assert_eq!(defaults["limits"]["maxNodes"], MAX_PLAN_NODES);
    assert_eq!(defaults["limits"]["maxUnits"], MAX_SHARD_UNITS);
}

#[test]
fn join_operator_configuration_and_bindings_are_strictly_validated() {
    let one = |node: Value| json!({"taskId": "t", "nodes": [node]});
    let interval_base = json!({
        "leftInput": "src",
        "rightInput": "src2",
        "leftKey": ["k"],
        "rightKey": ["k2"],
        "leftTime": "ts",
        "rightTime": "ts2",
        "boundMs": 1000
    });
    let lookup_base = json!({
        "leftInput": "src",
        "rightInput": "src2",
        "leftKey": ["k"],
        "rightKey": ["k2"]
    });
    let with = |base: &Value, key: &str, value: Value| {
        let mut config = base.clone();
        config[key] = value;
        config
    };
    let without = |base: &Value, key: &str| {
        let mut config = base.clone();
        config.as_object_mut().unwrap().remove(key);
        config
    };
    let interval = |config: Value| one(builtin_node("join", "flowra.interval-join", 1, config));
    let lookup = |config: Value| one(builtin_node("join", "flowra.lookup-join", 1, config));

    let cases: Vec<(Value, &str, &str)> = vec![
        (
            interval(with(&interval_base, "extra", json!(true))),
            "unknown_field",
            "/nodes/0/config/extra",
        ),
        (
            interval(without(&interval_base, "leftInput")),
            "required_field",
            "/nodes/0/config/leftInput",
        ),
        (
            interval(with(&interval_base, "leftInput", json!(7))),
            "invalid_type",
            "/nodes/0/config/leftInput",
        ),
        (
            interval(with(&interval_base, "leftInput", json!("bad id"))),
            "invalid_config",
            "/nodes/0/config/leftInput",
        ),
        (
            interval(with(&interval_base, "rightInput", json!("src"))),
            "invalid_config",
            "/nodes/0/config/rightInput",
        ),
        (
            interval(without(&interval_base, "leftKey")),
            "required_field",
            "/nodes/0/config/leftKey",
        ),
        (
            interval(with(&interval_base, "leftKey", json!([]))),
            "invalid_config",
            "/nodes/0/config/leftKey",
        ),
        (
            interval(with(&interval_base, "rightKey", json!(["a", "b"]))),
            "invalid_config",
            "/nodes/0/config/rightKey",
        ),
        (
            interval(without(&interval_base, "leftTime")),
            "required_field",
            "/nodes/0/config/leftTime",
        ),
        (
            interval(without(&interval_base, "rightTime")),
            "required_field",
            "/nodes/0/config/rightTime",
        ),
        (
            interval(without(&interval_base, "boundMs")),
            "required_field",
            "/nodes/0/config/boundMs",
        ),
        (
            interval(with(&interval_base, "boundMs", json!(-1))),
            "invalid_config",
            "/nodes/0/config/boundMs",
        ),
        (
            interval(with(&interval_base, "boundMs", json!(MAX_RETENTION_MS + 1))),
            "invalid_config",
            "/nodes/0/config/boundMs",
        ),
        (
            interval(with(&interval_base, "boundMs", json!(1.5))),
            "invalid_type",
            "/nodes/0/config/boundMs",
        ),
        (
            interval(with(&interval_base, "allowedLatenessMs", json!(-1))),
            "invalid_config",
            "/nodes/0/config/allowedLatenessMs",
        ),
        (
            interval(with(
                &interval_base,
                "allowedLatenessMs",
                json!(MAX_RETENTION_MS + 1),
            )),
            "invalid_config",
            "/nodes/0/config/allowedLatenessMs",
        ),
        (
            lookup(with(&lookup_base, "extra", json!(1))),
            "unknown_field",
            "/nodes/0/config/extra",
        ),
        (
            lookup(without(&lookup_base, "rightInput")),
            "required_field",
            "/nodes/0/config/rightInput",
        ),
        (
            lookup(with(&lookup_base, "rightInput", json!("src"))),
            "invalid_config",
            "/nodes/0/config/rightInput",
        ),
        (
            lookup(with(&lookup_base, "rightKey", json!(["a", "b"]))),
            "invalid_config",
            "/nodes/0/config/rightKey",
        ),
        (
            lookup(with(&lookup_base, "onMiss", json!("drop"))),
            "invalid_config",
            "/nodes/0/config/onMiss",
        ),
        (
            lookup(with(&lookup_base, "onMiss", json!(1))),
            "invalid_type",
            "/nodes/0/config/onMiss",
        ),
        (
            lookup(with(&lookup_base, "ttlMs", json!(0))),
            "invalid_config",
            "/nodes/0/config/ttlMs",
        ),
        (
            lookup(with(&lookup_base, "ttlMs", json!(-5))),
            "invalid_config",
            "/nodes/0/config/ttlMs",
        ),
        (
            lookup(with(&lookup_base, "ttlMs", json!(MAX_RETENTION_MS + 1))),
            "invalid_config",
            "/nodes/0/config/ttlMs",
        ),
        (
            lookup(with(&lookup_base, "ttlMs", json!(1000))),
            "required_field",
            "/nodes/0/config/rightTime",
        ),
        (
            lookup(with(&lookup_base, "rightTime", json!("ts"))),
            "invalid_config",
            "/nodes/0/config/rightTime",
        ),
        (
            lookup(with(&lookup_base, "leftFields", json!([]))),
            "invalid_config",
            "/nodes/0/config/leftFields",
        ),
        (
            lookup(with(&lookup_base, "rightFields", json!(["a", "a"]))),
            "invalid_config",
            "/nodes/0/config/rightFields",
        ),
    ];
    for (value, code, path) in cases {
        let error = error(&value);
        assert_eq!(error.code, code, "{value}: {error:?}");
        assert_eq!(error.path, path, "{value}: {error:?}");
    }

    let source_config = |mode: &str| {
        if mode == "append" {
            json!({"mode": "append"})
        } else {
            json!({"mode": mode, "key": ["id"]})
        }
    };
    let graph = |nodes: Vec<Value>, edges: Vec<Value>| json!({"taskId": "joins", "nodes": nodes, "edges": edges});
    let interval_config = |left: &str, right: &str| {
        json!({
            "leftInput": left,
            "rightInput": right,
            "leftKey": "order_id",
            "rightKey": "order_id",
            "leftTime": "ts",
            "rightTime": "ts",
            "boundMs": 60000
        })
    };
    let lookup_config = |left: &str, right: &str| {
        json!({
            "leftInput": left,
            "rightInput": right,
            "leftKey": "region",
            "rightKey": "id"
        })
    };
    // Valid interval join with both append inputs.
    let valid_interval = graph(
        vec![
            builtin_node("orders", "flowra.change-input", 1, source_config("append")),
            builtin_node(
                "shipments",
                "flowra.change-input",
                1,
                source_config("append"),
            ),
            builtin_node(
                "join",
                "flowra.interval-join",
                1,
                interval_config("orders", "shipments"),
            ),
            builtin_node("out", "flowra.append-sink", 1, json!({})),
        ],
        vec![
            json!({"from": "orders", "to": "join"}),
            json!({"from": "shipments", "to": "join"}),
            json!({"from": "join", "to": "out"}),
        ],
    );
    let compiled = compile(&valid_interval).unwrap();
    let join = compiled
        .nodes
        .iter()
        .find(|node| node.id == "join")
        .unwrap();
    assert_eq!(join.accepts, vec![ChangeMode::Append]);
    assert_eq!(join.produces, Some(ChangeMode::Append));
    assert!(join.stateful);
    assert_eq!(join.config["boundMs"], json!(60000));
    assert_eq!(join.config["allowedLatenessMs"], json!(0));

    // Valid lookup join with an upsert lookup input.
    let valid_lookup = graph(
        vec![
            builtin_node("orders", "flowra.change-input", 1, source_config("append")),
            builtin_node("regions", "flowra.change-input", 1, source_config("upsert")),
            builtin_node(
                "join",
                "flowra.lookup-join",
                1,
                lookup_config("orders", "regions"),
            ),
            builtin_node("out", "flowra.append-sink", 1, json!({})),
        ],
        vec![
            json!({"from": "orders", "to": "join"}),
            json!({"from": "regions", "to": "join"}),
            json!({"from": "join", "to": "out"}),
        ],
    );
    let compiled = compile(&valid_lookup).unwrap();
    let join = compiled
        .nodes
        .iter()
        .find(|node| node.id == "join")
        .unwrap();
    assert_eq!(
        join.accepts,
        vec![ChangeMode::Append, ChangeMode::Upsert, ChangeMode::Retract]
    );
    assert_eq!(join.produces, Some(ChangeMode::Append));
    assert_eq!(join.config["onMiss"], json!("skip"));
    assert!(join.config.get("ttlMs").is_none());
    assert!(join.config.get("rightTime").is_none());

    // A retract lookup input is also valid.
    let retract_lookup = graph(
        vec![
            builtin_node("orders", "flowra.change-input", 1, source_config("append")),
            builtin_node(
                "regions",
                "flowra.change-input",
                1,
                source_config("retract"),
            ),
            builtin_node(
                "join",
                "flowra.lookup-join",
                1,
                lookup_config("orders", "regions"),
            ),
            builtin_node("out", "flowra.append-sink", 1, json!({})),
        ],
        vec![
            json!({"from": "orders", "to": "join"}),
            json!({"from": "regions", "to": "join"}),
            json!({"from": "join", "to": "out"}),
        ],
    );
    assert!(compile(&retract_lookup).is_ok());

    // Mode, arity, binding and unknown-input errors.
    let binding_cases: Vec<(Value, &str, &str)> = vec![
        (
            graph(
                vec![
                    builtin_node("orders", "flowra.change-input", 1, source_config("retract")),
                    builtin_node(
                        "shipments",
                        "flowra.change-input",
                        1,
                        source_config("append"),
                    ),
                    builtin_node(
                        "join",
                        "flowra.interval-join",
                        1,
                        interval_config("orders", "shipments"),
                    ),
                    builtin_node("out", "flowra.append-sink", 1, json!({})),
                ],
                vec![
                    json!({"from": "orders", "to": "join"}),
                    json!({"from": "shipments", "to": "join"}),
                    json!({"from": "join", "to": "out"}),
                ],
            ),
            "unsupported_change_mode",
            "/edges/0",
        ),
        (
            graph(
                vec![
                    builtin_node("orders", "flowra.change-input", 1, source_config("retract")),
                    builtin_node("regions", "flowra.change-input", 1, source_config("upsert")),
                    builtin_node(
                        "join",
                        "flowra.lookup-join",
                        1,
                        lookup_config("orders", "regions"),
                    ),
                    builtin_node("out", "flowra.append-sink", 1, json!({})),
                ],
                vec![
                    json!({"from": "orders", "to": "join"}),
                    json!({"from": "regions", "to": "join"}),
                    json!({"from": "join", "to": "out"}),
                ],
            ),
            "unsupported_change_mode",
            "/edges/0",
        ),
        (
            graph(
                vec![
                    builtin_node("orders", "flowra.change-input", 1, source_config("append")),
                    builtin_node("regions", "flowra.change-input", 1, source_config("append")),
                    builtin_node(
                        "join",
                        "flowra.lookup-join",
                        1,
                        lookup_config("orders", "regions"),
                    ),
                    builtin_node("out", "flowra.append-sink", 1, json!({})),
                ],
                vec![
                    json!({"from": "orders", "to": "join"}),
                    json!({"from": "regions", "to": "join"}),
                    json!({"from": "join", "to": "out"}),
                ],
            ),
            "unsupported_change_mode",
            "/edges/1",
        ),
        (
            graph(
                vec![
                    builtin_node("orders", "flowra.change-input", 1, source_config("append")),
                    builtin_node("regions", "flowra.change-input", 1, source_config("upsert")),
                    builtin_node(
                        "join",
                        "flowra.lookup-join",
                        1,
                        lookup_config("ghost", "regions"),
                    ),
                    builtin_node("out", "flowra.append-sink", 1, json!({})),
                ],
                vec![
                    json!({"from": "orders", "to": "join"}),
                    json!({"from": "regions", "to": "join"}),
                    json!({"from": "join", "to": "out"}),
                ],
            ),
            "unknown_node",
            "/nodes/2/config/leftInput",
        ),
        (
            graph(
                vec![
                    builtin_node("orders", "flowra.change-input", 1, source_config("append")),
                    builtin_node("regions", "flowra.change-input", 1, source_config("upsert")),
                    builtin_node(
                        "shipments",
                        "flowra.change-input",
                        1,
                        source_config("append"),
                    ),
                    builtin_node(
                        "join",
                        "flowra.lookup-join",
                        1,
                        lookup_config("orders", "regions"),
                    ),
                    builtin_node("out", "flowra.append-sink", 1, json!({})),
                ],
                vec![
                    json!({"from": "orders", "to": "join"}),
                    json!({"from": "shipments", "to": "join"}),
                    json!({"from": "join", "to": "out"}),
                ],
            ),
            "invalid_join_input",
            "/edges/1",
        ),
        (
            graph(
                vec![
                    builtin_node("orders", "flowra.change-input", 1, source_config("append")),
                    builtin_node("regions", "flowra.change-input", 1, source_config("upsert")),
                    builtin_node(
                        "join",
                        "flowra.lookup-join",
                        1,
                        lookup_config("orders", "regions"),
                    ),
                    builtin_node("out", "flowra.append-sink", 1, json!({})),
                ],
                vec![
                    json!({"from": "orders", "to": "join"}),
                    json!({"from": "join", "to": "out"}),
                ],
            ),
            "missing_input",
            "/nodes/2",
        ),
        (
            graph(
                vec![
                    builtin_node("orders", "flowra.change-input", 1, source_config("append")),
                    builtin_node("regions", "flowra.change-input", 1, source_config("upsert")),
                    builtin_node(
                        "shipments",
                        "flowra.change-input",
                        1,
                        source_config("append"),
                    ),
                    builtin_node(
                        "join",
                        "flowra.lookup-join",
                        1,
                        lookup_config("orders", "regions"),
                    ),
                    builtin_node("out", "flowra.append-sink", 1, json!({})),
                ],
                vec![
                    json!({"from": "orders", "to": "join"}),
                    json!({"from": "regions", "to": "join"}),
                    json!({"from": "shipments", "to": "join"}),
                    json!({"from": "join", "to": "out"}),
                ],
            ),
            "too_many_inputs",
            "/nodes/3",
        ),
        (
            graph(
                vec![
                    builtin_node("orders", "flowra.change-input", 1, source_config("append")),
                    builtin_node(
                        "shipments",
                        "flowra.change-input",
                        1,
                        source_config("append"),
                    ),
                    builtin_node(
                        "join",
                        "flowra.interval-join",
                        1,
                        interval_config("orders", "shipments"),
                    ),
                    builtin_node("out", "flowra.append-sink", 1, json!({})),
                ],
                vec![json!({"from": "orders", "to": "join"})],
            ),
            "missing_input",
            "/nodes/2",
        ),
        (
            graph(
                vec![
                    builtin_node("orders", "flowra.change-input", 1, source_config("append")),
                    builtin_node(
                        "shipments",
                        "flowra.change-input",
                        1,
                        source_config("append"),
                    ),
                    builtin_node(
                        "join",
                        "flowra.interval-join",
                        1,
                        interval_config("orders", "shipments"),
                    ),
                    builtin_node("out", "flowra.append-sink", 1, json!({})),
                ],
                vec![
                    json!({"from": "orders", "to": "join"}),
                    json!({"from": "orders", "to": "join"}),
                    json!({"from": "shipments", "to": "join"}),
                    json!({"from": "join", "to": "out"}),
                ],
            ),
            "duplicate_edge",
            "/edges/1",
        ),
    ];
    for (value, code, path) in binding_cases {
        let error = error(&value);
        assert_eq!(error.code, code, "{value}: {error:?}");
        assert_eq!(error.path, path, "{value}: {error:?}");
    }
}
