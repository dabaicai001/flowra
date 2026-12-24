"""F13 integration: five-step sync wizard, progress/lag, pause/resume, calibration and diagnostics.

Uses a disposable MySQL 8.0 instance only. The script creates isolated source
and target databases, starts a real Coordinator, Worker, CLI and Studio, and
optionally drives the browser wizard via studio-e2e/f13.mjs.
"""
from contextlib import ExitStack, contextmanager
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


def checks(label, count=[0]):
    count[0] += 1
    return count[0]


def wait(check, seconds=45, label="condition"):
    until = time.monotonic() + seconds
    last = None
    while time.monotonic() < until:
        result = check()
        if result:
            return result
        last = result
        time.sleep(.05)
    raise AssertionError(f"timed out waiting for {label}: {last}")


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@contextmanager
def database(directory):
    if os.environ.get("FLOWRA_DISPOSABLE_MYSQL") != "yes" or not __debug__:
        raise RuntimeError("Requires disposable MySQL and enabled assertions")
    admin = Path(os.environ["FLOWRA_TEST_PASSWORD_FILE"]).read_text().strip()
    sql_port = int(os.environ["FLOWRA_TEST_MYSQL_PORT"])
    target_sql_port = int(os.environ.get("FLOWRA_F13_TARGET_PORT", sql_port))
    source_db = "f13s_" + secrets.token_hex(5)
    target_db = "f13t_" + secrets.token_hex(5)
    snap_db = "f13n_" + secrets.token_hex(5)
    ui_db = "f13u_" + secrets.token_hex(5)
    password = secrets.token_hex(20)
    with ExitStack() as cleanup:
        source_db_conn = cleanup.enter_context(pymysql.connect(
            host="127.0.0.1", port=sql_port, user="root", password=admin, autocommit=True,
            cursorclass=pymysql.cursors.DictCursor))
        target_db_conn = cleanup.enter_context(pymysql.connect(
            host="127.0.0.1", port=target_sql_port, user="root", password=admin, autocommit=True,
            cursorclass=pymysql.cursors.DictCursor))
        src = cleanup.enter_context(source_db_conn.cursor())
        tgt = cleanup.enter_context(target_db_conn.cursor())
        src.execute(f"CREATE DATABASE {source_db}")
        cleanup.callback(src.execute, f"DROP DATABASE {source_db}")
        for name in (target_db, snap_db, ui_db):
            tgt.execute(f"CREATE DATABASE {name}")
            cleanup.callback(tgt.execute, f"DROP DATABASE {name}")
        users = {}
        # Source and target are separate disposable instances: target ledger
        # DDL and writes must never enter the source instance's binlog.
        reader = "f13_reader_" + secrets.token_hex(4)
        src.execute(f"CREATE USER '{reader}'@'%%' IDENTIFIED BY %s", (password,))
        cleanup.callback(src.execute, f"DROP USER '{reader}'@'%'")
        src.execute(f"GRANT SELECT ON {source_db}.* TO '{reader}'@'%'")
        src.execute(f"GRANT REPLICATION CLIENT, REPLICATION SLAVE ON *.* TO '{reader}'@'%'")
        writer = "f13_writer_" + secrets.token_hex(4)
        tgt.execute(f"CREATE USER '{writer}'@'%%' IDENTIFIED BY %s", (password,))
        cleanup.callback(tgt.execute, f"DROP USER '{writer}'@'%'")
        for name in (target_db, snap_db, ui_db):
            tgt.execute(f"GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, CREATE TEMPORARY TABLES "
                        f"ON {name}.* TO '{writer}'@'%'")
        src.execute(f"USE {source_db}")
        src.execute("""CREATE TABLE orders(id BIGINT PRIMARY KEY, amount DECIMAL(10,2),
                       note VARCHAR(50))""")
        src.execute("SET SESSION cte_max_recursion_depth=10000")
        src.execute(f"""INSERT INTO orders WITH RECURSIVE n AS
            (SELECT 0 AS i UNION ALL SELECT i+1 FROM n WHERE i+1<{ROWS})
            SELECT i, i/100, IF(i%3=0, NULL, IF(i%2, '测试', '普通')) FROM n""")
        for name in (target_db, snap_db, ui_db):
            tgt.execute(f"USE {name}")
            tgt.execute("""CREATE TABLE orders(id BIGINT PRIMARY KEY, amount DECIMAL(10,2),
                           note VARCHAR(50))""")
        tgt.execute(f"USE {target_db}")
        tgt.execute("""INSERT INTO orders VALUES(999999,77.77,'extra'),
                       (1200,1.00,'extra2'),(1300,2.00,'extra3'),
                       (0,999.99,'wrong'),(1,5.55,'wrong'),(2,3.33,'wrong')""")
        tgt.execute(f"USE {snap_db}")
        tgt.execute("INSERT INTO orders VALUES(999998,1.11,'snap-extra'),(5,0.00,'wrong')")
        tgt.execute(f"USE {ui_db}")
        tgt.execute("INSERT INTO orders VALUES(999997,2.22,'ui-extra'),(7,0.00,'wrong')")
        stage = directory
        (directory / "profiles.json").write_text(json.dumps({
            "reader": dict(user=reader, password=password, database=source_db,
                           port=sql_port, stage=str(stage))}))
        (directory / "sink-profiles.json").write_text(json.dumps({
            "writer": dict(user=writer, password=password, database=target_db,
                           port=target_sql_port, sourceStage=str(stage)),
            "writer_snap": dict(user=writer, password=password, database=snap_db,
                                port=target_sql_port, sourceStage=str(stage)),
            "writer_ui": dict(user=writer, password=password, database=ui_db,
                              port=target_sql_port, sourceStage=str(stage)),
        }))
        yield src, tgt, source_db, target_db, snap_db, ui_db, password


@contextmanager
def process(directory, name, *args, source_policy=None, sink_policy=None, extra_env=None):
    env = dict(os.environ)
    for key in ("FLOWRA_SOURCE_POLICY", "FLOWRA_SINK_POLICY", "FLOWRA_TEST_PASSWORD_FILE"):
        env.pop(key, None)
    if source_policy:
        env["FLOWRA_SOURCE_POLICY"] = str(source_policy)
    if sink_policy:
        env["FLOWRA_SINK_POLICY"] = str(sink_policy)
    if extra_env:
        env.update(extra_env)
    child = subprocess.Popen([binary(name), *args], cwd=directory, env=env,
                             stdout=subprocess.DEVNULL)
    try:
        yield child
    finally:
        if child.poll() is None:
            child.terminate()
        try:
            child.wait(timeout=5)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait(timeout=5)


def main(directory):
    cluster = directory / "run/cluster"
    subprocess.run([binary("examples/dev_cluster")], cwd=directory, check=True)
    address = f"127.0.0.1:{port()}"
    for path in cluster.glob("*.json"):
        config = json.loads(path.read_text())
        config["control"]["address"] = address
        path.write_text(json.dumps(config))
    with database(directory) as (src, tgt, source_db, target_db, snap_db, ui_db, password), \
            ExitStack() as stack:
        def start(role, node, *args, **policies):
            return stack.enter_context(process(directory, "flowra-" + role, "--config",
                                               cluster / (node + ".json"), *args, **policies))

        def cli(*args, data=None, error=None, ready=False):
            proc = subprocess.run([binary("flowra"), *args, "--json"], cwd=directory,
                                  input=json.dumps(data).encode() if data is not None else b"",
                                  capture_output=True, timeout=15)
            assert password.encode() not in proc.stdout + proc.stderr
            if ready and proc.returncode:
                return False
            response = json.loads(proc.stdout)
            if error:
                assert proc.returncode != 0, response
                assert response["error"]["code"] == error, response
                return response
            assert response["ok"], response
            return response["result"]

        def invoke(operation, data, request_id=None, dry=False, confirm=None, error=None):
            args = ["invoke", operation]
            if dry:
                args.append("--dry-run")
            elif request_id is None:
                request_id = secrets.token_hex(8)
            if request_id:
                args += ["--request-id", request_id]
            if confirm:
                args += ["--confirm", confirm]
            proc = subprocess.run([binary("flowra"), *args, "--json"], cwd=directory,
                                  input=json.dumps(data).encode(), capture_output=True, timeout=15)
            assert password.encode() not in proc.stdout + proc.stderr
            response = json.loads(proc.stdout)
            if error:
                assert proc.returncode != 0, response
                assert response["error"]["code"] == error, response
                return response
            assert response["ok"], response
            return response["result"]

        def sync(sync_id="sync-main"):
            return cli("resources", "get", "sync", sync_id)["resource"]

        def wait_sync(predicate, label, sync_id="sync-main", seconds=45):
            def current():
                record = sync(sync_id)
                return record if predicate(record) else None
            try:
                return wait(current, seconds, label)
            except AssertionError:
                record = sync(sync_id)
                print("TIMEOUT", label, json.dumps({
                    "status": record["status"], "generation": record["progress"]["generation"],
                    "phase": record["progress"]["phase"], "activeStep": record["progress"]["activeStep"],
                    "incremental": record["progress"]["incremental"], "applied": record["progress"]["applied"],
                    "lag": record["progress"]["lag"], "lastError": record["progress"]["lastError"],
                    "history": record["history"][-6:],
                }, ensure_ascii=False), flush=True)
                raise

        def save(payload, revision=None, request_id=None):
            payload = dict(payload)
            payload.setdefault("syncId", "sync-main")
            if revision is not None:
                payload["expectedRevision"] = revision
            return invoke("syncs.save", payload, request_id or secrets.token_hex(8))

        def test_and_wait(sync_id="sync-main"):
            invoke("syncs.test", {"syncId": sync_id}, secrets.token_hex(8))
            return wait_sync(
                lambda record: record["status"] == "draft"
                and record["checks"]["source"] and record["checks"]["target"]
                and record["checks"]["source"]["state"] != "pending"
                and record["checks"]["target"]["state"] != "pending",
                "connection checks", sync_id)

        def source_rows():
            src.execute(f"SELECT id, CAST(amount AS CHAR) AS amount, note FROM {source_db}.orders "
                        "ORDER BY id")
            return [(r["id"], r["amount"], r["note"]) for r in src.fetchall()]

        def target_rows(db_name):
            tgt.execute(f"SELECT id, CAST(amount AS CHAR) AS amount, note FROM {db_name}.orders "
                        "ORDER BY id")
            return [(r["id"], r["amount"], r["note"]) for r in tgt.fetchall()]

        def ledger(db_name):
            tgt.execute(f"SELECT seq,head,schema_version,schema_digest FROM {db_name}."
                        "_flowra_sink_state")
            return tgt.fetchone()

        def batch_count(db_name):
            tgt.execute(f"SELECT COUNT(*) AS n FROM {db_name}._flowra_sink_batches")
            return tgt.fetchone()["n"]

        def ledger_tables(db_name):
            tgt.execute("SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA=%s "
                        "AND TABLE_NAME LIKE '_flowra_sink_%%'", (db_name,))
            return [row["TABLE_NAME"] for row in tgt.fetchall()]

        def write_source(*statements):
            src.execute("BEGIN")
            for statement, args in statements:
                src.execute(statement.replace("{orders}", f"{source_db}.orders"), args)
            src.execute("COMMIT")

        start("coordinator", "coordinator")
        wait(lambda: cli("capabilities", ready=True))
        source_pin = invoke("plugins.install", {"path": str(SOURCE_PACKAGE)})["plugin"]
        sink_pin = invoke("plugins.install", {"path": str(SINK_PACKAGE)})["plugin"]
        assert source_pin["version"] == "0.3.0" and source_pin["type"] == "source"
        assert sink_pin["version"] == "0.2.0" and sink_pin["type"] == "sink"
        assert sink_pin["placement"] == "outputs" and sink_pin["outputLevel"] == "end_to_end_exactly_once"
        checks("catalog plugin versions")
        source_policy = directory / "source-policy.json"
        source_policy.write_text(json.dumps([
            dict(plugin={k: source_pin[k] for k in ("id", "version", "digest")},
                 python=sys.executable, profiles=str(directory / "profiles.json"))]))
        sink_policy = directory / "sink-policy.json"
        sink_policy.write_text(json.dumps([
            dict(plugin={k: sink_pin[k] for k in ("id", "version", "digest")},
                 python=sys.executable, profiles=str(directory / "sink-profiles.json"))]))
        start("worker", "worker-a", source_policy=source_policy, sink_policy=sink_policy)
        wait(lambda: (lambda items: items and {p["id"] for p in items[0]["resources"].get("plugins", [])} >= {SOURCE_PLUGIN["id"], SINK_PLUGIN["id"]})(cli("resources", "list", "node")["items"]), label="worker plugins")
        checks("worker registered")

        # Catalog, capabilities, permissions.
        caps = cli("capabilities")
        assert "sync" in [r["type"] for r in caps["resources"]]
        for op in ("syncs.save", "syncs.test", "syncs.start", "syncs.pause", "syncs.resume",
                   "syncs.calibrate", "syncs.diagnose"):
            assert op in [o["id"] for o in caps["operations"]], op
        desc = cli("capabilities", "describe", "syncs.calibrate")["operation"]
        assert desc["confirmationRequired"] is True and desc["dryRun"] is True and desc["mutating"] is True
        assert "progress" in desc["outputSchema"]["properties"]
        checks("capabilities sync operations")

        base_source = {"plugin": SOURCE_PLUGIN, "config": {"profile": "reader", "shard_rows": 1000}}
        base_target = {"plugin": SINK_PLUGIN, "config": {"profile": "writer", "schema_policy": "block"}}
        main_spec = {
            "syncId": "sync-main", "name": "订单同步", "workerId": "worker-a",
            "source": base_source, "target": base_target, "pollIntervalMs": 500,
        }
        denied = cli("--identity", "viewer", "invoke", "syncs.save", "--request-id", "viewer-save",
                     data=main_spec, error="permission_denied")
        assert denied["error"]["kind"] == "access_denied"
        record = save(main_spec, request_id="save-main-1")
        assert record["revision"] == 1 and record["status"] == "draft"
        assert record["wizard"]["currentStep"] == 1 and record["wizard"]["readyToStart"] is False
        assert record["wizard"]["blockers"][0]["code"] == "connection_test_required"
        invoke("syncs.save", dict(main_spec, name="改名", expectedRevision=0), "stale-rev", error="sync_revision_conflict")
        invoke("syncs.start", {"syncId": "sync-main"}, "start-too-early", error="connection_test_required")
        checks("draft save, optimistic conflict and start gate")

        record = test_and_wait()
        src_check = record["checks"]["source"]
        tgt_check = record["checks"]["target"]
        assert src_check["state"] == "ok" and tgt_check["state"] == "ok", record["checks"]
        assert "orders" in src_check["result"]["tables"]
        assert src_check["result"]["preflight"]["rowImage"] == "FULL"
        assert src_check["result"]["preflight"]["rowMetadata"] == "FULL"
        assert src_check["result"]["preflight"]["checksum"] == "CRC32"
        assert tgt_check["result"]["sink"]["connected"] is True
        assert tgt_check["result"]["sink"]["table"] is None
        assert record["wizard"]["currentStep"] == 2
        assert ledger_tables(target_db) == []
        checks("step 1 connections and read-only test")

        # Selecting a non-existent table points back to /source/config/table.
        record = save({"syncId": "sync-main", "table": "missing_table"}, record["revision"])
        record = test_and_wait()
        assert record["checks"]["source"]["state"] == "error"
        error = record["checks"]["source"]["error"]
        assert error["code"] == "table_not_found" and error["path"] == "/config/table", error
        blocker = next(b for b in record["wizard"]["blockers"] if b["code"] == "table_not_found")
        assert blocker["path"] == "/source/config/table" and blocker["step"] == "tables", blocker
        assert record["wizard"]["currentStep"] == 2
        checks("field error for unknown table")

        record = save({"syncId": "sync-main", "table": "orders"}, record["revision"])
        record = test_and_wait()
        assert record["checks"]["source"]["result"]["schema"]
        columns = [c["name"] for c in record["checks"]["source"]["result"]["schema"]]
        assert columns == ["id", "amount", "note"], columns
        sink_check = record["checks"]["target"]["result"]["sink"]
        assert sink_check["tableExists"] is True and sink_check["hasExistingRows"] is True
        assert sink_check["ledger"] is None
        assert [c["name"] for c in sink_check["columns"]] == columns
        assert record["mapping"]["status"] == "matched" and record["mapping"]["matchedColumns"] == 3
        assert record["wizard"]["currentStep"] == 4
        assert any(b["code"] == "mapping_unconfirmed" for b in record["wizard"]["blockers"])
        invoke("syncs.start", {"syncId": "sync-main"}, "start-unconfirmed", error="mapping_unconfirmed")
        record = save({"syncId": "sync-main", "mapping": {"confirmed": True}}, record["revision"])
        assert record["wizard"]["readyToStart"] is True and record["wizard"]["currentStep"] == 5
        checks("steps 2-4 table columns, target introspection and mapping confirmation")

        # Viewer reads and diagnoses.
        viewer_record = cli("--identity", "viewer", "resources", "get", "sync", "sync-main")["resource"]
        assert viewer_record["wizard"]["readyToStart"] is True
        viewer_diag = cli("--identity", "viewer", "invoke", "syncs.diagnose",
                          "--request-id", "viewer-diag", data={"syncId": "sync-main"})
        assert viewer_diag["status"] == "incomplete" and viewer_diag["issues"]
        cli("--identity", "viewer", "invoke", "syncs.start", "--request-id", "viewer-start",
            data={"syncId": "sync-main"}, error="permission_denied")
        checks("viewer can read/diagnose but cannot start")

        # Start: full baseline reconciles target rows, then incremental polling.
        expected_base = source_rows()
        started = invoke("syncs.start", {"syncId": "sync-main"}, "start-main-1")
        assert started["status"] in ("running", "pausing")
        invoke("syncs.start", {"syncId": "sync-main"}, "start-main-again", error="sync_already_started")
        record = wait_sync(lambda r: r["progress"]["base"]["state"] == "done"
                           and r["progress"]["applied"]["seq"] >= 1, "base applied")
        assert record["progress"]["base"]["rowsRead"] == ROWS and record["progress"]["base"]["shards"] == 2
        assert record["progress"]["applied"]["written"] == ROWS and record["progress"]["applied"]["deleted"] == 3
        assert record["progress"]["applied"]["rows"] == ROWS
        assert [i for i in expected_base] == target_rows(target_db)
        ledger_row = ledger(target_db)
        assert ledger_row["seq"] == record["progress"]["applied"]["seq"]
        assert ledger_row["head"] == record["progress"]["applied"]["lastHandle"]
        checks("start, baseline reconciliation and progress/ledger agreement")

        # Paused/locked config rejects edits.
        invoke("syncs.save", {"syncId": "sync-main", "name": "不可修改", "expectedRevision": record["revision"]},
               "edit-running", error="sync_not_editable")
        checks("running config immutable")

        # Incremental change is visible with lag, then idle does not accumulate lag.
        write_source(
            ("UPDATE {orders} SET amount=88.88, note=NULL WHERE id=5", ()),
            ("DELETE FROM {orders} WHERE id=10", ()),
            ("INSERT INTO {orders} VALUES(2000,12.34,'新增')", ()),
            ("UPDATE {orders} SET id=2500 WHERE id=499", ()),
        )
        record = wait_sync(lambda r: r["progress"]["incremental"]["changes"] >= 4
                           and r["progress"]["applied"]["seq"] >= 2, "incremental changes applied")
        expected = source_rows()
        assert target_rows(target_db) == expected
        assert record["progress"]["lag"]["lastEndToEndLagMs"] is not None
        idle = wait_sync(lambda r: r["progress"]["lag"]["state"] == "idle", "idle lag state")
        assert idle["progress"]["lag"]["endToEndLagMs"] is None
        assert idle["progress"]["lag"]["backlogChanges"] == 0
        assert idle["progress"]["lag"]["lastEndToEndLagMs"] is not None
        checks("incremental progress, measured lag and idle semantics")

        # Pause at a safe boundary; paused task does not consume new source events.
        invoke("syncs.pause", {"syncId": "sync-main"}, "pause-main")
        paused = wait_sync(lambda r: r["status"] == "paused", "paused")
        assert paused["progress"]["phase"] == "paused"
        paused_seq = paused["progress"]["applied"]["seq"]
        write_source(
            ("UPDATE {orders} SET amount=99.99, note='暂停期间' WHERE id=100", ()),
            ("DELETE FROM {orders} WHERE id=1000", ()),
            ("INSERT INTO {orders} VALUES(5000,7.50,'恢复后')", ()),
        )
        paused_expected = source_rows()
        time.sleep(1.4)
        still = sync()
        assert still["status"] == "paused" and still["progress"]["applied"]["seq"] == paused_seq
        assert target_rows(target_db) != paused_expected
        assert still["progress"]["incremental"]["changes"] == paused["progress"]["incremental"]["changes"]
        checks("pause waits for boundary and freezes polling")

        invoke("syncs.resume", {"syncId": "sync-main"}, "resume-main")
        record = wait_sync(lambda r: r["status"] == "running"
                           and r["progress"]["incremental"]["changes"] >= paused["progress"]["incremental"]["changes"] + 3,
                           "resumed incremental changes")
        assert target_rows(target_db) == paused_expected
        checks("resume continues from committed source handle without gaps")

        # Force a source binlog gap: the next poll must fail visibly, not skip.
        invoke("syncs.pause", {"syncId": "sync-main"}, "pause-before-gap")
        paused = wait_sync(lambda r: r["status"] == "paused", "paused before gap")
        last_handle = ledger(target_db)["head"]
        src.execute("FLUSH BINARY LOGS")
        src.execute("SHOW MASTER STATUS")
        current_log = src.fetchone()["File"]
        src.execute(f"PURGE BINARY LOGS TO '{current_log}'")
        write_source(("UPDATE {orders} SET amount=3.21, note='断档' WHERE id=7", ()))
        # Ensure a new binlog file beyond the cursor exists and old cursor file is gone.
        src.execute("FLUSH BINARY LOGS")
        invoke("syncs.resume", {"syncId": "sync-main"}, "resume-gap")
        failed = wait_sync(lambda r: r["status"] == "failed", "binlog gap failure")
        diag = invoke("syncs.diagnose", {"syncId": "sync-main"}, "diag-gap")
        assert diag["status"] == "error", diag
        gap_issue = next(i for i in diag["issues"] if i["code"] == "binlog_gap")
        assert "orders" in gap_issue["message"] and "binlog" in gap_issue["message"].lower()
        assert any(a["id"] == "calibrate" for a in gap_issue["actions"])
        assert diag["lastValid"]["sourceHandle"] == last_handle
        assert diag["lastValid"]["sourcePosition"]["file"]
        assert ledger(target_db)["seq"] == failed["progress"]["applied"]["seq"]
        checks("binlog_gap failure, diagnostics and last valid position")

        # Calibration requires an explicit dry-run scope and a bound confirmation token.
        invoke("syncs.calibrate", {"syncId": "sync-main"}, "calibrate-no-preview", error="confirmation_required")
        tgt.execute(f"UPDATE {target_db}.orders SET amount=123.45, note='损坏' WHERE id=20")
        tgt.execute(f"INSERT INTO {target_db}.orders VALUES(999999,9.99,'多余')")
        before_calibration = target_rows(target_db)
        preview = invoke("syncs.calibrate", {"syncId": "sync-main"}, "calibrate-preview-1", dry=True,
                         confirm=None)
        assert preview["dryRun"] is True
        scope = preview["preview"]["scope"]
        assert scope["action"] == "rebuild_baseline" and scope["affectedTable"] == "orders"
        assert scope["source"]["readsAllRows"] is True
        assert scope["target"]["destructive"] is True and scope["target"]["deletesExtraTargetRows"] is True
        assert scope["target"]["overwritesMatchingKeys"] is True
        assert scope["lineage"]["previousGeneration"] == 1
        assert scope["lineage"]["previousSourceHandle"] == last_handle
        assert preview["confirmation"]["token"] and preview["confirmation"]["expiresAtMs"] > 0
        assert sync()["status"] == "failed" and target_rows(target_db) == before_calibration
        token = preview["confirmation"]["token"]
        invoke("syncs.calibrate", {"syncId": "sync-main"}, "calibrate-bad-token", confirm="bad-token",
               error="confirmation_invalid")
        calibrated = invoke("syncs.calibrate", {"syncId": "sync-main"}, "calibrate-confirm-1", confirm=token)
        assert calibrated["status"] in ("running", "pausing")
        done = wait_sync(lambda r: r["progress"]["generation"] == 2
                         and r["progress"]["base"]["state"] == "done"
                         and r["progress"]["applied"]["seq"] > failed["progress"]["applied"]["seq"],
                         "calibration rebase applied")
        expected_after = source_rows()
        assert target_rows(target_db) == expected_after
        assert any(row[0] == 7 for row in expected_after) and any(row[0] == 7 for row in target_rows(target_db))
        assert not any(row[0] == 999999 for row in target_rows(target_db))
        assert done["calibrations"][0]["generation"] == 2
        assert done["calibrations"][0]["previousStatus"] == "failed"
        assert len(done["calibrations"]) == 1
        # New generation keeps streaming.
        write_source(("UPDATE {orders} SET amount=1.25, note='校准后' WHERE id=0", ()))
        again = wait_sync(lambda r: target_rows(target_db) == source_rows() and
                           r["progress"]["applied"]["seq"] > done["progress"]["applied"]["seq"],
                          "post-calibration incremental")
        assert again["progress"]["generation"] == 2
        checks("calibration scope preview, one-time confirmation and rebaseline")

        # Snapshot-only mode completes after the reconciled base batch.
        snap_spec = {
            "syncId": "sync-snap", "name": "仅快照", "workerId": "worker-a",
            "source": base_source, "mode": "snapshot_only",
            "target": {"plugin": SINK_PLUGIN, "config": {"profile": "writer_snap", "schema_policy": "block"}},
        }
        record = save(snap_spec, request_id="save-snap-1")
        record = test_and_wait("sync-snap")
        assert record["mode"] == "snapshot_only"
        record = save({"syncId": "sync-snap", "table": "orders"}, record["revision"])
        record = test_and_wait("sync-snap")
        # Snapshot-only test does not require incremental binlog metadata.
        assert record["checks"]["source"]["state"] == "ok"
        record = save({"syncId": "sync-snap", "mapping": {"confirmed": True}}, record["revision"])
        assert record["wizard"]["readyToStart"] is True
        invoke("syncs.start", {"syncId": "sync-snap"}, "start-snap-1")
        completed = wait_sync(lambda r: r["status"] == "completed", "snapshot completion", "sync-snap")
        assert completed["progress"]["phase"] == "completed" and completed["progress"]["base"]["rowsRead"] == ROWS
        expected_snap = source_rows()
        assert target_rows(snap_db) == expected_snap
        assert batch_count(snap_db) == 1
        time.sleep(.7)
        assert target_rows(snap_db) == expected_snap
        checks("snapshot_only completes after reconciled base")

        # Optional real-browser E2E against the same cluster and MySQL.
        if os.environ.get("FLOWRA_F13_BROWSER"):
            url = f"127.0.0.1:{port()}"
            start("studio", "studio", "--development", "--config", cluster / "coordinator.json", "--listen", url)
            subprocess.run(["node", ROOT / "studio-e2e/f13.mjs", "http://" + url], check=True)
            checks("browser wizard, pause/resume and calibration")

        print(f"F13 OK {checks('x')} checks: wizard, progress/lag, pause/resume, calibration, diagnostics")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="flowra-f13-") as temp:
        main(Path(temp))
