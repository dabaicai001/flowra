//! Run with scripts/test-kafka-export.sh. No credentials or test data are persisted.
use base64::{Engine, engine::general_purpose::STANDARD};
use flowra_native_sdk::{read_frame, write_frame};
use serde_json::{Value, json};
use std::{
    env,
    io::Write,
    process::{Child, Command, Stdio},
};

struct Plugin(Child);
impl Drop for Plugin {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
fn plugin(binary: &str, doc: Value, stream: &str, attempt: u64) -> Plugin {
    let root = env::var("K01_ROOT").unwrap();
    let path = format!("{root}/{binary}-{stream}.json");
    std::fs::write(&path, doc.to_string()).unwrap();
    let mut cmd = Command::new(format!("{}/{binary}", env::var("BIN").unwrap()));
    cmd.env_clear()
        .env("FLOWRA_NATIVE_PROFILES", path)
        .env("FLOWRA_VAULT", format!("{root}/vault"))
        .env("FLOWRA_VAULT_KEY_FILE", format!("{root}/key"));
    if attempt > 0 {
        cmd.env(
            "FLOWRA_NATIVE_SYNC_FENCE",
            json!({"syncId":stream,"generation":1,"attempt":attempt}).to_string(),
        );
    }
    Plugin(
        cmd.stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    )
}
impl Plugin {
    fn request(&mut self, operation: &str, config: &Value, input: Value) -> Value {
        let req = json!({"apiVersion":"native-v1","id":1,"operation":operation,"config":config,"input":input});
        write_frame(
            self.0.stdin.as_mut().unwrap(),
            &serde_json::to_vec(&req).unwrap(),
        )
        .unwrap();
        let data = read_frame(self.0.stdout.as_mut().unwrap())
            .unwrap()
            .unwrap();
        serde_json::from_slice(&data).unwrap()
    }
    fn call(&mut self, operation: &str, config: &Value, input: Value) -> Value {
        let resp = self.request(operation, config, input);
        assert_eq!(resp["ok"], true, "{operation}: {}", resp["error"]);
        resp["result"].clone()
    }
}
fn sql(mysql: bool, statement: &str) {
    let name = env::var("K01_NAME").unwrap();
    let mut cmd = Command::new("docker");
    cmd.args(["exec", "-i"]);
    if mysql {
        cmd.arg(format!("{name}-mysql")).args([
            "sh",
            "-c",
            "MYSQL_PWD=$MYSQL_ROOT_PASSWORD exec mysql -uroot shop",
        ]);
    } else {
        cmd.arg(format!("{name}-pg")).args([
            "psql",
            "-X",
            "-q",
            "-U",
            "postgres",
            "-v",
            "ON_ERROR_STOP=1",
        ]);
    }
    let mut child = cmd.stdin(Stdio::piped()).spawn().unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(statement.as_bytes())
        .unwrap();
    assert!(child.wait().unwrap().success());
}

#[test]
#[ignore = "requires isolated TLS services created by scripts/test-kafka-export.sh"]
fn databases_to_kafka() {
    let net = env::var("K01_SUBNET").unwrap();
    let root = env::var("K01_ROOT").unwrap();
    let ca = format!("{root}/ca.crt");
    let db = json!({"host":format!("{net}.10"),"port":5432,"database":"postgres","user_secret":"pgu","password_secret":"pgp","ca":ca});
    let state = json!({"backend":"postgres","host":db["host"],"port":5432,"database":"postgres","user_secret":"pgu","password_secret":"pgp","ca_cert":ca});
    let objects = json!({"endpoint":format!("https://{net}.13:9000"),"region":"us-east-1","bucket":"orders","extra_ca_cert":ca,"access_key_secret":"access","secret_key_secret":"secret"});
    let mut src_state = state.clone();
    src_state["migrate"] = json!(true);
    let mysql = json!({"profiles":{"p":{"mysql":{"host":format!("{net}.12"),"port":3306,"database":"shop","user_secret":"myu","password_secret":"myp","ca_cert":ca,"server_name":"mysql.internal"},"state":src_state,"objects":objects}}});
    for (base, is_mysql) in [(0, true), (3, false)] {
        let mut handles = vec![json!("start"); 3];
        for stage in 0..2 {
            if stage == 1 {
                sql(
                    is_mysql,
                    "INSERT INTO orders VALUES (2,20); UPDATE orders SET price=NULL WHERE id=1; DELETE FROM orders WHERE id=2;",
                );
            }
            // Run the load generator only after all formats have read the same changes.
            for i in [1, 2, 0] {
                let format = &["flowra", "canal", "debezium"][i];
                let partition = base + i;
                let stream = format!("orders{partition}");
                let endpoint = json!({"kind":"kafka","brokers":[format!("{net}.11:9093")],"topic":"orders","partition":partition,"ca":ca,"certificate":format!("{root}/client/server.crt"),"key_secret":"client"});
                let mut profile = json!({"stream":stream,"batches":db,"endpoint":endpoint});
                let mut src = if is_mysql {
                    profile["mysql"] = json!({"state":state,"objects":objects});
                    plugin("flowra-mysql-source", mysql.clone(), &stream, 0)
                } else {
                    plugin(
                        "flowra-postgres-cdc",
                        json!({"feeds":{"p":{"stream":stream,"source":db,"batches":db}}}),
                        &stream,
                        0,
                    )
                };
                let c = json!({"profile":"p","cdc":handles[i],"table":"orders","follow_seconds":0});
                assert_eq!(
                    src.call("discover", &c, json!({}))["schema"]
                        .as_array()
                        .unwrap()
                        .len(),
                    2
                );
                let s = src.call("snapshot", &c, json!({"snapshotId":format!("{stream}-g1")}));
                let handle = s["snapshot"]["handle"].clone();
                assert!(handle.is_string());
                let target = json!({"exports":{"out":profile}});
                let cfg = json!({"profile":"out","schema_policy":"block","format":format,"batch_rows":2,"batch_bytes":524288});
                let mut sink = plugin("flowra-kafka-sink", target.clone(), &stream, stage * 2 + 1);
                assert_eq!(
                    sink.call("test", &cfg, json!({"table":"orders"}))["sink"]["format"],
                    *format
                );
                let input = json!({"batch":handle});
                if stage == 0 {
                    let mut invalid = cfg.clone();
                    invalid["batch_bytes"] = json!(4095);
                    assert_eq!(
                        sink.request("apply", &invalid, input.clone())["error"]["code"],
                        "invalid_batch_limits"
                    );
                }
                let result = sink.call("apply", &cfg, input.clone());
                assert_eq!(result["sink"]["table"], "orders");
                assert_eq!(result["sink"].get("parent"), s["snapshot"].get("parent"));
                assert_eq!(result["sink"]["seq"], stage + 1);
                assert_eq!(result["sink"]["rows"], if stage == 0 { 1 } else { 3 });
                assert_eq!(result["sink"]["requests"], if stage == 0 { 1 } else { 2 });
                drop(sink);
                let mut retry = plugin("flowra-kafka-sink", target.clone(), &stream, stage * 2 + 2);
                assert_eq!(
                    retry.call("apply", &cfg, input)["sink"]["alreadyApplied"],
                    true
                );
                let mut switched = cfg.clone();
                switched["format"] = json!(if i == 0 { "canal" } else { "flowra" });
                assert_eq!(
                    retry.request("test", &switched, json!({}))["error"]["code"],
                    "binding_changed"
                );
                handles[i] = handle.clone();
                if stage == 0 {
                    continue;
                }
                let mut reader = plugin(
                    "flowra-kafka-source",
                    json!({"streams":{"p":{"stream":stream,"batches":db,"endpoint":endpoint}}}),
                    &stream,
                    0,
                );
                let mut events = vec![];
                while events.len() < 4 {
                    let page = reader.call(
                        "read",
                        &json!({"profile":"p"}),
                        json!({"offset":events.len(),"limit":10}),
                    );
                    let records = page["records"].as_array().unwrap();
                    assert!(!records.is_empty());
                    for r in records {
                        let ev = &r["event"];
                        assert!(ev["headersBase64"]["flowra.event_id"].is_string());
                        let decode = |k: &str| {
                            serde_json::from_slice::<Value>(
                                &STANDARD.decode(ev[k].as_str().unwrap()).unwrap(),
                            )
                            .unwrap()
                        };
                        assert_eq!(decode("keyBase64")["id"], [1, 2, 1, 2][events.len()]);
                        events.push(decode("valueBase64"));
                    }
                }
                if i == 1 {
                    assert_eq!(events[0]["data"][0]["price"], "10");
                    assert_eq!(events[2]["old"], json!([{"price":"10"}]));
                    assert_eq!(events[2]["data"][0]["price"], Value::Null);
                    assert_eq!(events[3]["type"], "DELETE");
                } else {
                    for (event, op) in events.iter().zip(["r", "c", "u", "d"]) {
                        assert_eq!(event["op"], op);
                    }
                    let images = if i == 0 {
                        &events[2]["record"]
                    } else {
                        &events[2]
                    };
                    assert_eq!(images["before"]["price"], 10);
                    assert_eq!(images["after"], json!({"id":1,"price":null}));
                }
                assert_eq!(
                    reader.call(
                        "read",
                        &json!({"profile":"p"}),
                        json!({"offset":4,"limit":1})
                    )["records"],
                    json!([])
                );
                println!("PASS mysql={is_mysql} {format} snapshot+insert+update+delete+restart");
                if i == 0 {
                    let mut mirrors = vec![];
                    for backend in ["mysql", "postgres"] {
                        let connection = if backend == "mysql" {
                            json!({"host":format!("{net}.12"),"port":3306,"database":"shop","ca":ca,"user_secret":"myu","password_secret":"myp"})
                        } else {
                            db.clone()
                        };
                        let doc = json!({"mirrors":{"m":{"stream":stream,"backend":backend,"partition":partition,"batches":db,"target":connection}}});
                        mirrors.push(plugin(
                            "flowra-kafka-mirror",
                            doc,
                            &format!("{stream}{backend}"),
                            0,
                        ));
                    }
                    let mut offset = 0;
                    let mut c = c;
                    let mut cfg = cfg;
                    let mut producer = plugin("flowra-kafka-sink", target.clone(), &stream, 5);
                    c["cdc"] = handle;
                    let mut next_id = 100;
                    // Initial four events, warmup, one-record sends, three steady windows, then a burst.
                    for (round, n) in [4, 400, 400, 400, 400, 400, 1600].into_iter().enumerate() {
                        let mut sent = 0;
                        let mut requests = 0;
                        let mut publish = 0u128;
                        let mut stage_us = 0u128;
                        let mut writes = [0u128; 2];
                        if round > 0 {
                            let tuples = (next_id..next_id + n)
                                .map(|id| format!("({id},{id})"))
                                .collect::<Vec<_>>()
                                .join(",");
                            next_id += n;
                            sql(is_mysql, &format!("INSERT INTO orders VALUES {tuples};"));
                            cfg["batch_rows"] = json!(if round == 2 { 1 } else { 500 });
                            while sent < n {
                                let snap = src.call(
                                    "snapshot",
                                    &c,
                                    json!({"snapshotId":format!("{stream}-g1")}),
                                );
                                let h = &snap["snapshot"]["handle"];
                                let begin = std::time::Instant::now();
                                let r = producer.call("apply", &cfg, json!({"batch":h}));
                                publish += begin.elapsed().as_micros();
                                assert_eq!(r["sink"]["parent"], c["cdc"]);
                                c["cdc"] = h.clone();
                                let count = r["sink"]["rows"].as_u64().unwrap();
                                assert!(count > 0);
                                sent += count;
                                requests += r["sink"]["requests"].as_u64().unwrap();
                            }
                            assert_eq!(sent, n);
                            assert_eq!(
                                requests,
                                if round == 2 {
                                    n
                                } else if is_mysql {
                                    n.div_ceil(500)
                                } else {
                                    n.div_ceil(400)
                                }
                            );
                        }
                        let end = offset + n;
                        while offset < end {
                            let begin = std::time::Instant::now();
                            let staged = reader.call(
                                "snapshot",
                                &json!({"profile":"p","offset":offset}),
                                json!({"snapshotId":"read"}),
                            );
                            stage_us += begin.elapsed().as_micros();
                            let input = json!({"batch":staged["snapshot"]["handle"]});
                            let next = staged["snapshot"]["next"].as_u64().unwrap();
                            assert!(next > offset && next <= end);
                            for (j, mirror) in mirrors.iter_mut().enumerate() {
                                let cfg = json!({"profile":"m","schema_policy":"block"});
                                if round == 0 && offset == 0 {
                                    assert_eq!(
                                        mirror.call("inspect", &cfg, input.clone())["sink"]["nextOffset"],
                                        0
                                    );
                                }
                                let begin = std::time::Instant::now();
                                let applied = mirror.call("apply", &cfg, input.clone());
                                writes[j] += begin.elapsed().as_micros();
                                assert_eq!(applied["sink"]["nextOffset"], next);
                                if round == 0 {
                                    assert_eq!(
                                        mirror.call("apply", &cfg, input.clone())["sink"]["alreadyApplied"],
                                        true
                                    );
                                }
                            }
                            offset = next;
                        }
                        println!(
                            "window source_mysql={is_mysql} round={round} rows={n} sends={requests} produce_us={publish} stage_us={stage_us} mysql_us={} pg_us={}",
                            writes[0], writes[1]
                        );
                    }
                    // Kafka has acknowledged both records when the ledger update fails.
                    sql(
                        is_mysql,
                        "UPDATE orders SET price=501 WHERE id=100; UPDATE orders SET price=100 WHERE id=100;",
                    );
                    let snap =
                        src.call("snapshot", &c, json!({"snapshotId":format!("{stream}-g1")}));
                    let batch = json!({"batch":snap["snapshot"]["handle"]});
                    sql(false, "CREATE FUNCTION fail_ack() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'ack'; END $$;
                        CREATE TRIGGER fail_ack BEFORE UPDATE OF head ON flowra_io.export_heads FOR EACH ROW EXECUTE FUNCTION fail_ack();");
                    let failed = producer.request("apply", &cfg, batch.clone());
                    assert_eq!(failed["error"]["code"], "commit_unknown");
                    drop(producer);
                    sql(
                        false,
                        "DROP TRIGGER fail_ack ON flowra_io.export_heads; DROP FUNCTION fail_ack();",
                    );
                    let mut retry = plugin("flowra-kafka-sink", target, &stream, 6);
                    assert_eq!(
                        retry.call("inspect", &cfg, batch.clone())["sink"]["pending"],
                        true
                    );
                    assert_eq!(retry.call("apply", &cfg, batch)["sink"]["rows"], 2);
                    let mut written = [0, 0];
                    let mut duplicates = [0, 0];
                    let end = offset + 4;
                    while offset < end {
                        let staged = reader.call(
                            "snapshot",
                            &json!({"profile":"p","offset":offset}),
                            json!({"snapshotId":"retry"}),
                        );
                        let next = staged["snapshot"]["next"].as_u64().unwrap();
                        assert!(next > offset && next <= end);
                        for (j, mirror) in mirrors.iter_mut().enumerate() {
                            let out = mirror.call(
                                "apply",
                                &json!({"profile":"m","schema_policy":"block"}),
                                json!({"batch":staged["snapshot"]["handle"]}),
                            );
                            assert_eq!(out["sink"]["nextOffset"], next);
                            written[j] += out["sink"]["written"].as_u64().unwrap();
                            duplicates[j] += out["sink"]["replayed"].as_u64().unwrap();
                        }
                        offset = next;
                    }
                    assert_eq!(duplicates, [2, 2]);
                    assert_eq!(written, [1, 1]);
                    println!(
                        "PASS {stream} post-produce ledger fault, restart, coalescing and replay"
                    );
                }
            }
        }
    }
}
