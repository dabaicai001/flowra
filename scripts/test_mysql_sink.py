"""F12 MySQL idempotent sink fixture. Purges logs! Use only a disposable server."""
from contextlib import contextmanager, ExitStack
import importlib.util
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import tempfile
import time

import pymysql

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "target/debug"
SOURCE_PACKAGE = ROOT / "connectors/mysql-source"
SINK_PACKAGE = ROOT / "connectors/mysql-sink"
SOURCE_PLUGIN = {"id": "org.flowra.mysql.snapshot", "version": "0.3.0"}
SINK_PLUGIN = {"id": "org.flowra.mysql.sink", "version": "0.2.0"}
ROWS = 1200


def binary(name):
    return BIN / (name + (".exe" if os.name == "nt" else ""))


def wait(check, seconds=25):
    until = time.monotonic() + seconds
    while time.monotonic() < until:
        result = check()
        if result:
            return result
        time.sleep(.05)
    raise AssertionError(f"timed out: {check}")


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def classifier_checks():
    spec = importlib.util.spec_from_file_location("flowra_mysql_sink", SINK_PACKAGE / "plugin.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    old = [{"name": "id", "type": "integer", "native": "bigint", "nullable": False, "primary": True},
           {"name": "amount", "type": "string", "native": "decimal(10,2)", "nullable": True,
            "primary": False}]

    def target(*columns):
        return [dict({"has_default": True, "auto_increment": False}, **col) for col in columns]

    assert module.classify(old, target(*old)) is None
    added = old + [{"name": "memo", "type": "string", "native": "varchar(20)", "nullable": True,
                    "primary": False}]
    assert module.classify(old, target(*added))[:2] == ("additive", "columns_added")
    required = old + [{"name": "must", "type": "integer", "native": "int", "nullable": False,
                       "primary": False, "has_default": False}]
    result = module.classify(old, target(*required))
    assert result[:2] == ("dangerous", "incompatible_added_column"), result
    narrowed = [old[0], dict(old[1], native="decimal(2,2)")]
    assert module.classify(old, target(*narrowed))[:2] == ("dangerous", "column_changed")
    renamed = [old[0], dict(old[1], name="total")]
    assert module.classify(old, target(*renamed))[:2] == ("dangerous", "column_removed")
    new_pk = [dict(old[0], primary=False), old[1]]
    new_pk.append({"name": "id2", "type": "integer", "native": "bigint", "nullable": False,
                   "primary": True})
    assert module.classify(old, target(*new_pk))[:2] == ("dangerous", "primary_key_changed")


@contextmanager
def database(directory):
    if os.environ.get("FLOWRA_DISPOSABLE_MYSQL") != "yes" or not __debug__:
        raise RuntimeError("Requires disposable MySQL and enabled assertions")
    admin = Path(os.environ["FLOWRA_TEST_PASSWORD_FILE"]).read_text().strip()
    sql_port = int(os.environ["FLOWRA_TEST_MYSQL_PORT"])
    source_db = "f12s_" + secrets.token_hex(5)
    target_db = "f12t_" + secrets.token_hex(5)
    password = secrets.token_hex(20)
    with pymysql.connect(host="127.0.0.1", port=sql_port, user="root", password=admin,
                         autocommit=True, cursorclass=pymysql.cursors.DictCursor) as db, \
            db.cursor() as cur, ExitStack() as cleanup:
        cur.execute(f"CREATE DATABASE {source_db}")
        cleanup.callback(cur.execute, f"DROP DATABASE {source_db}")
        cur.execute(f"CREATE DATABASE {target_db}")
        cleanup.callback(cur.execute, f"DROP DATABASE {target_db}")
        users = {}
        for alias, grants in [
            ("reader", [f"GRANT SELECT ON {source_db}.* TO '%s'@'%%'",
                        "GRANT REPLICATION CLIENT, REPLICATION SLAVE ON *.* TO '%s'@'%%'"]),
            ("writer", [f"GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, CREATE TEMPORARY TABLES "
                        f"ON {target_db}.* TO '%s'@'%%'"]),
            ("limited", [f"GRANT SELECT ON {target_db}.* TO '%s'@'%%'"]),
        ]:
            user = "f12_" + alias + "_" + secrets.token_hex(4)
            cur.execute(f"CREATE USER '{user}'@'%%' IDENTIFIED BY %s", (password,))
            cleanup.callback(cur.execute, f"DROP USER '{user}'@'%'")
            for grant in grants:
                cur.execute(grant % user)
            users[alias] = user
        cur.execute(f"USE {source_db}")
        cur.execute("""CREATE TABLE orders(id BIGINT PRIMARY KEY, amount DECIMAL(10,2),
                       note VARCHAR(50))""")
        cur.execute("SET SESSION cte_max_recursion_depth=10000")
        cur.execute(f"""INSERT INTO orders WITH RECURSIVE n AS
            (SELECT 0 AS i UNION ALL SELECT i+1 FROM n WHERE i+1<{ROWS})
            SELECT i, i/100, IF(i%3=0, NULL, IF(i%2, '测试', '普通')) FROM n""")
        cur.execute(f"USE {target_db}")
        cur.execute("""CREATE TABLE orders(id BIGINT PRIMARY KEY, amount DECIMAL(10,2),
                       note VARCHAR(50))""")
        # Extra keys must disappear on the base batch; shared keys start wrong.
        cur.execute("""INSERT INTO orders VALUES(999999,77.77,'extra'),
                       (1200,1.00,'extra2'),(1300,2.00,'extra3'),
                       (0,999.99,'wrong'),(1,5.55,'wrong'),(2,3.33,'wrong')""")
        source_stage = directory
        (directory / "profiles.json").write_text(json.dumps({
            "reader": dict(user=users["reader"], password=password, database=source_db,
                           port=sql_port, stage=str(source_stage))}))
        (directory / "sink-profiles.json").write_text(json.dumps({
            "writer": dict(user=users["writer"], password=password, database=target_db,
                           port=sql_port, sourceStage=str(source_stage)),
            "limited": dict(user=users["limited"], password=password, database=target_db,
                            port=sql_port, sourceStage=str(source_stage)),
        }))
        yield cur, source_db, target_db, password


@contextmanager
def process(directory, name, *args, source_policy=None, sink_policy=None):
    env = dict(os.environ)
    for key in ("FLOWRA_SOURCE_POLICY", "FLOWRA_SINK_POLICY", "FLOWRA_TEST_PASSWORD_FILE"):
        env.pop(key, None)
    if source_policy:
        env["FLOWRA_SOURCE_POLICY"] = str(source_policy)
    if sink_policy:
        env["FLOWRA_SINK_POLICY"] = str(sink_policy)
    child = subprocess.Popen([binary(name), *args], cwd=directory, env=env,
                             stdout=subprocess.DEVNULL)
    try:
        yield child
    finally:
        if child.poll() is None:
            child.terminate()
        child.wait(timeout=5)


def main(directory):
    classifier_checks()
    cluster = directory / "run/cluster"
    subprocess.run([binary("examples/dev_cluster")], cwd=directory, check=True)
    address = f"127.0.0.1:{port()}"
    for path in cluster.glob("*.json"):
        config = json.loads(path.read_text())
        config["control"]["address"] = address
        path.write_text(json.dumps(config))
    with database(directory) as (cur, source_db, target_db, password), ExitStack() as stack:
        def start(role, node, **policies):
            return stack.enter_context(process(directory, "flowra-" + role, "--config",
                                               cluster / (node + ".json"), **policies))

        def cli(*args, data=None, error=None, ready=False):
            proc = subprocess.run([binary("flowra"), *args, "--json"], cwd=directory,
                                  input=json.dumps(data).encode() if data else b"",
                                  capture_output=True, timeout=10)
            assert password.encode() not in proc.stdout + proc.stderr
            if ready and proc.returncode:
                return False
            response = json.loads(proc.stdout)
            if error:
                assert response["error"]["code"] == error, response
                return response
            assert response["ok"], response
            return response["result"]

        def invoke(operation, data, **kw):
            return cli("invoke", operation, "--request-id", secrets.token_hex(8), data=data, **kw)

        def status(job):
            return cli("resources", "get", "job", job["job_id"])["resource"]

        def finish(job, error=None):
            def terminal():
                current = status(job)
                return current if current["state"] in ("Failed", "Completed", "Cancelled") else None
            current = wait(terminal, 70)
            print(job["job_id"], current["state"], current.get("error", {}), flush=True)
            if error:
                assert current["state"] == "Failed" and error in str(current["error"]), current
                return current
            assert current["state"] == "Completed", current
            assert current["assignments"][0]["worker"] == "worker-a"
            return current["result"]

        def submit(name, data):
            return invoke("jobs.submit", dict(data, jobId=name))

        def source_job(name, cdc, follow=0):
            spec = dict(plugin=SOURCE_PLUGIN, operation="snapshot",
                        config=dict(profile="reader", table="orders", shard_rows=500, cdc=cdc,
                                    follow_seconds=follow),
                        input={"snapshotId": "sink-live"},
                        placement=dict(mode="required", workerIds=["worker-a"]))
            return finish(submit(name, spec))["snapshot"]

        def sink_spec(operation, batch, profile="writer", policy=None, plugin=None, placement=None):
            config = {"profile": profile}
            if policy is not None:
                config["schema_policy"] = policy
            return dict(plugin=plugin or SINK_PLUGIN, operation=operation, config=config,
                        input={"batch": batch},
                        placement=placement or dict(mode="required", workerIds=["worker-a"]))

        def sink_job(name, operation, batch, error=None, **kw):
            result = finish(submit(name, sink_spec(operation, batch, **kw)), error=error)
            return None if error else result["sink"]

        def source_rows():
            cur.execute(f"SELECT id, CAST(amount AS CHAR) AS amount, note FROM {source_db}.orders "
                        "ORDER BY id")
            return [(r["id"], r["amount"], r["note"]) for r in cur.fetchall()]

        def target_rows(extra=False):
            columns = "id, CAST(amount AS CHAR) AS amount, note"
            if extra:
                columns += ", memo"
            cur.execute(f"SELECT {columns} FROM {target_db}.orders ORDER BY id")
            if extra:
                return [(r["id"], r["amount"], r["note"], r["memo"]) for r in cur.fetchall()]
            return [(r["id"], r["amount"], r["note"]) for r in cur.fetchall()]

        def ledger():
            cur.execute(f"SELECT seq,head,schema_version,schema_digest FROM {target_db}."
                        "_flowra_sink_state")
            return cur.fetchone()

        def batch_count():
            cur.execute(f"SELECT COUNT(*) AS n FROM {target_db}._flowra_sink_batches")
            return cur.fetchone()["n"]

        def schema_history():
            cur.execute(f"SELECT change_id, version, classification, decision FROM {target_db}."
                        "_flowra_sink_schema ORDER BY change_id")
            return cur.fetchall()

        def write_source(*statements):
            cur.execute("BEGIN")
            for statement, args in statements:
                cur.execute(statement.replace("{orders}", f"{source_db}.orders"), args)
            cur.execute("COMMIT")

        start("coordinator", "coordinator")
        wait(lambda: cli("capabilities", ready=True))
        source_pin = invoke("plugins.install", {"path": str(SOURCE_PACKAGE)})["plugin"]
        sink_pin = invoke("plugins.install", {"path": str(SINK_PACKAGE)})["plugin"]
        assert source_pin["version"] == "0.3.0" and source_pin["type"] == "source"
        assert sink_pin["type"] == "sink" and sink_pin["placement"] == "outputs"
        assert sink_pin["permissions"] == ["python-sink-v1"]
        assert sink_pin["outputLevel"] == "end_to_end_exactly_once"
        # A test-only copy commits the target transaction and then exits before
        # replying, to exercise a lost commit response with the real protocol.
        fault = directory / "fault-sink"
        fault.mkdir()
        (fault / "plugin.toml").write_text(
            (SINK_PACKAGE / "plugin.toml").read_text(encoding="utf8")
            .replace(SINK_PLUGIN["id"], "org.test.mysql.sink.fault")
            .replace("MySQL 幂等批写", "目标提交响应丢失测试"), encoding="utf8")
        (fault / "schema.json").write_bytes((SINK_PACKAGE / "schema.json").read_bytes())
        script = (SINK_PACKAGE / "plugin.py").read_text(encoding="utf8")
        commit = "def commit_batch(db):\n    db.commit()"
        assert commit in script
        (fault / "plugin.py").write_text(
            script.replace(commit, commit + "\n    os._exit(9)", 1), encoding="utf8")
        fault_pin = invoke("plugins.install", {"path": str(fault)})["plugin"]
        source_policy = directory / "source-policy.json"
        source_policy.write_text(json.dumps([
            dict(plugin={k: source_pin[k] for k in ("id", "version", "digest")},
                 python=sys.executable, profiles=str(directory / "profiles.json"))]))
        sink_policy = directory / "sink-policy.json"
        sink_policy.write_text(json.dumps([
            dict(plugin={k: artifact[k] for k in ("id", "version", "digest")},
                 python=sys.executable, profiles=str(directory / "sink-profiles.json"))
            for artifact in (sink_pin, fault_pin)]))
        start("worker", "worker-a", source_policy=source_policy, sink_policy=sink_policy)
        nodes = wait(lambda: cli("resources", "list", "node")["items"])
        plugins = nodes[0]["resources"].get("plugins", [])
        assert {p["id"] for p in plugins} == {
            SOURCE_PLUGIN["id"], SINK_PLUGIN["id"], "org.test.mysql.sink.fault"}, plugins
        print("MySQL sink plugin ready", flush=True)
        plugin = cli("resources", "get", "plugin", "org.flowra.mysql.sink@0.2.0")["resource"]
        assert plugin["type"] == "sink" and plugin["placement"] == "outputs"
        assert plugin["outputLevel"] == "end_to_end_exactly_once"
        assert [(f["key"], f.get("default")) for f in plugin["form"]["fields"]] == [
            ("profile", None), ("schema_policy", "block")]

        base = source_job("source-base", "start")
        assert base["parent"] is None and base["base"]["rowCount"] == ROWS
        handle = base["handle"]
        expected_base = source_rows()
        write_source(
            ("UPDATE {orders} SET amount=88.88, note=NULL WHERE id=5", ()),
            ("DELETE FROM {orders} WHERE id=10", ()),
            ("INSERT INTO {orders} VALUES(2000,12.34,'新增')", ()),
            ("UPDATE {orders} SET id=2500 WHERE id=499", ()))
        write_source(
            ("UPDATE {orders} SET amount=1.25, note='修改' WHERE id=0", ()),
            ("UPDATE {orders} SET id=3000 WHERE id=6", ()),
            ("DELETE FROM {orders} WHERE id=7", ()),
            ("INSERT INTO {orders} VALUES(2501,NULL,NULL)", ()),
            ("UPDATE {orders} SET amount=2.50, note=NULL WHERE id=1", ()))
        delta1 = source_job("source-delta1", base["handle"])
        expected_delta1 = source_rows()
        write_source(
            ("UPDATE {orders} SET amount=99.99, note=NULL WHERE id=100", ()),
            ("DELETE FROM {orders} WHERE id=1000", ()),
            ("INSERT INTO {orders} VALUES(5000,7.50,'新增2')", ()))
        delta2 = source_job("source-delta2", delta1["handle"])
        expected_delta2 = source_rows()
        write_source(
            ("UPDATE {orders} SET amount=2.50, note='改' WHERE id=2", ()),
            ("INSERT INTO {orders} VALUES(5001,1.11,NULL)", ()),
            ("DELETE FROM {orders} WHERE id=3", ()))
        delta3 = source_job("source-delta3", delta2["handle"])
        expected_delta3 = source_rows()
        write_source(
            ("INSERT INTO {orders} VALUES(5002,3.21,'危险')", ()),
            ("DELETE FROM {orders} WHERE id=4", ()))
        delta4 = source_job("source-delta4", delta3["handle"])
        expected_delta4 = source_rows()
        assert expected_base != expected_delta1 != expected_delta3 != expected_delta4
        assert delta1["parent"] == base["handle"] and delta1["transactions"] == 2
        assert delta1["changes"] == 9, delta1
        assert delta2["parent"] == delta1["handle"] and delta2["transactions"] == 1
        assert len(expected_base) == len(expected_delta1) == len(expected_delta2) == ROWS
        # Every source batch is now captured. Target writes (including the
        # sink ledger's CREATE TABLE) are also written to this disposable
        # instance's binlog, so no further source replay scans those positions.
        invalid = dict(sink_spec("apply", handle), jobId="sink-invalid-batch")
        invalid["input"] = {"batch": "xyz"}
        cli("invoke", "jobs.submit", "--request-id", "invalid-sink-batch", data=invalid,
            error="invalid_batch_handle")
        invalid = dict(sink_spec("apply", handle, policy="auto"), jobId="sink-invalid-policy")
        cli("invoke", "jobs.submit", "--request-id", "invalid-sink-policy", data=invalid,
            error="invalid_schema_policy")
        unbound = dict(sink_spec("inspect", handle), jobId="sink-unbound",
                       placement={"mode": "auto"})
        cli("invoke", "jobs.submit", "--request-id", "unbound-sink", data=unbound,
            error="sink_worker_required")
        cli("--identity", "viewer", "invoke", "jobs.submit", "--request-id", "denied-sink",
            data=dict(sink_spec("apply", handle), jobId="denied-sink"),
            error="permission_denied")
        invoke("jobs.preview", sink_spec("apply", handle), error="unsupported_operation")
        preview = finish(invoke("jobs.preview", sink_spec("inspect", handle)))["sink"]
        assert preview["schemaStatus"] == "uninitialized" and preview["batchStatus"] == "next"
        assert preview["output"]["level"] == "end_to_end_exactly_once"
        cur.execute("SELECT COUNT(*) AS n FROM information_schema.TABLES WHERE "
                    "TABLE_SCHEMA=%s AND TABLE_NAME LIKE %s", (target_db, "_flowra_sink_%"))
        assert cur.fetchone()["n"] == 0, "inspect must not create ledger tables"
        finish(submit("sink-unknown", sink_spec("apply", handle, profile="absent")),
               "profile_unavailable")
        finish(submit("sink-limited", sink_spec("apply", handle, profile="limited")),
               "permission_denied")

        base_result = sink_job("sink-base", "apply", handle)
        assert base_result["applied"] and not base_result["alreadyApplied"]
        assert base_result["kind"] == "base" and base_result["seq"] == 1
        assert base_result["rows"] == ROWS and base_result["written"] == ROWS
        assert base_result["deleted"] == 3, base_result
        assert base_result["output"] == {"level": "end_to_end_exactly_once",
                                        "scope": "single_table_batch"}
        assert target_rows() == expected_base
        state = ledger()
        assert (state["seq"], state["head"], state["schema_version"]) == (1, handle, 1)
        assert batch_count() == 1
        history = schema_history()
        assert [(r["classification"], r["decision"]) for r in history] == [("initial", "applied")]
        replay = sink_job("sink-replay-base", "apply", handle)
        assert not replay["applied"] and replay["alreadyApplied"] and replay["rows"] == ROWS
        assert replay["seq"] == 1 and target_rows() == expected_base and batch_count() == 1

        result = sink_job("sink-delta1", "apply", delta1["handle"])
        assert result["applied"] and result["kind"] == "incremental" and result["seq"] == 2
        assert result["rows"] == 9 and result["written"] == 7 and result["deleted"] == 7, result
        assert result["transactions"] == 2 and target_rows() == expected_delta1
        state = ledger()
        assert (state["seq"], state["head"]) == (2, delta1["handle"])
        finish(submit("sink-stale-base", sink_spec("apply", base["handle"])), "stale_batch")
        assert ledger()["head"] == delta1["handle"] and batch_count() == 2
        assert target_rows() == expected_delta1

        fault_spec = dict(sink_spec("apply", delta2["handle"]), plugin={
            "id": "org.test.mysql.sink.fault", "version": SINK_PLUGIN["version"]})
        finish(submit("sink-fault-commit", fault_spec), "sink_process_failed")
        assert target_rows() == expected_delta2, "the target transaction committed before crash"
        state = ledger()
        assert (state["seq"], state["head"]) == (3, delta2["handle"]) and batch_count() == 3
        retry = sink_job("sink-retry-delta2", "apply", delta2["handle"])
        assert not retry["applied"] and retry["alreadyApplied"] and retry["seq"] == 3
        assert retry["rows"] == 3 and target_rows() == expected_delta2 and batch_count() == 3

        before_delta3 = target_rows()
        assert before_delta3 == expected_delta2
        cur.execute(f"ALTER TABLE {target_db}.orders ADD COLUMN memo VARCHAR(20) NULL "
                    "DEFAULT 'added'")
        finish(submit("sink-additive-blocked", sink_spec("apply", delta3["handle"])),
               "schema_change_blocked")
        assert target_rows() == before_delta3
        state = ledger()
        assert (state["seq"], state["head"], state["schema_version"]) == (
            3, delta2["handle"], 1)
        history = schema_history()
        assert [(r["classification"], r["decision"]) for r in history] == [
            ("initial", "applied"), ("columns_added", "blocked")], history
        preview = finish(invoke("jobs.preview", sink_spec("inspect", delta3["handle"])))["sink"]
        assert preview["schemaStatus"] == "additive" and preview["batchStatus"] == "next"
        assert preview["schemaClassification"] == "columns_added"
        result = sink_job("sink-additive-applied", "apply", delta3["handle"], policy="additive")
        assert result["applied"] and result["seq"] == 4 and result["schemaVersion"] == 2
        assert target_rows() == expected_delta3
        assert {row[3] for row in target_rows(extra=True)} == {"added"}
        state = ledger()
        assert (state["seq"], state["head"], state["schema_version"]) == (
            4, delta3["handle"], 2)
        history = schema_history()
        assert [(r["classification"], r["decision"]) for r in history] == [
            ("initial", "applied"), ("columns_added", "blocked"),
            ("columns_added", "applied")], history

        before_delta4 = target_rows(extra=True)
        cur.execute(f"ALTER TABLE {target_db}.orders DROP COLUMN note")
        finish(submit("sink-danger-blocked", sink_spec("apply", delta4["handle"], policy="additive")),
               "schema_change_blocked")
        finish(submit("sink-danger-retry", sink_spec("apply", delta4["handle"], policy="additive")),
               "schema_change_blocked")
        cur.execute(f"SELECT id, CAST(amount AS CHAR) AS amount, memo FROM {target_db}.orders "
                    "ORDER BY id")
        after_drop = [(r["id"], r["amount"], r["memo"]) for r in cur.fetchall()]
        assert after_drop == [(r[0], r[1], r[3]) for r in before_delta4]
        state = ledger()
        assert (state["seq"], state["head"], state["schema_version"]) == (
            4, delta3["handle"], 2)
        history = schema_history()
        assert [(r["classification"], r["decision"]) for r in history] == [
            ("initial", "applied"), ("columns_added", "blocked"),
            ("columns_added", "applied"), ("column_removed", "blocked")], history
        preview = finish(invoke("jobs.preview", sink_spec("inspect", delta4["handle"])))["sink"]
        assert preview["schemaStatus"] == "blocked"
        assert preview["schemaClassification"] == "column_removed"
        assert preview["batchStatus"] == "next" and preview["ledger"]["seq"] == 4
        assert batch_count() == 4
        print("F12 OK", ROWS, "rows, 4 batches, "
              "commit-response loss, replay, stale write, additive/dangerous DDL", flush=True)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="flowra-f12-") as temp:
        main(Path(temp))
