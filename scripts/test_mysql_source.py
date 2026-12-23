"""F10/F11 MySQL 8.0 fixture. Purges logs! Use only a disposable server."""
from bisect import bisect_right
from contextlib import closing, contextmanager, ExitStack
import hashlib
import json
import os
from pathlib import Path
import secrets
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time

import pymysql

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "target/debug"
PACKAGE = ROOT / "connectors/mysql-source"
PLUGIN = {"id": "org.flowra.mysql.snapshot", "version": "0.3.0"}
ROWS = 180_000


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


@contextmanager
def database(directory):
    if os.environ.get("FLOWRA_DISPOSABLE_MYSQL") != "yes" or not __debug__:
        raise RuntimeError("Requires disposable MySQL and enabled assertions")
    admin = Path(os.environ["FLOWRA_TEST_PASSWORD_FILE"]).read_text().strip()
    sql_port = int(os.environ["FLOWRA_TEST_MYSQL_PORT"])
    name = "f10_" + secrets.token_hex(5)
    password = secrets.token_hex(20)
    with pymysql.connect(host="127.0.0.1", port=sql_port, user="root", password=admin,
                         autocommit=True) as db, db.cursor() as cur, ExitStack() as cleanup:
        cur.execute(f"CREATE DATABASE {name}")
        cleanup.callback(cur.execute, f"DROP DATABASE {name}")
        cur.execute(f"USE {name}")
        profiles = {}
        for alias in ["reader", "limited"]:
            user = name + alias
            cur.execute(f"CREATE USER '{user}'@'%%' IDENTIFIED BY %s", (password,))
            cleanup.callback(cur.execute, f"DROP USER '{user}'@'%'")
            cur.execute(f"GRANT SELECT ON {name}.* TO '{user}'@'%'")
            if alias == "reader":
                cur.execute(f"GRANT REPLICATION CLIENT, REPLICATION SLAVE ON *.* TO '{user}'@'%'")
            profiles[alias] = dict(user=user, password=password, database=name,
                                   port=sql_port, stage=str(directory))
        (directory / "profiles.json").write_text(json.dumps(profiles))
        cur.execute("CREATE TABLE empty_table(id BIGINT PRIMARY KEY)")
        cur.execute("CREATE TABLE no_key(id INT NOT NULL UNIQUE)")
        cur.execute("CREATE TABLE orders(id BIGINT PRIMARY KEY, amount DECIMAL(10,2), note VARCHAR(50))")
        cur.execute("SET SESSION cte_max_recursion_depth=200000")
        cur.execute(f"""INSERT INTO orders WITH RECURSIVE n AS
            (SELECT 0 AS i UNION ALL SELECT i+1 FROM n WHERE i+1<{ROWS})
            SELECT IF(i={ROWS-1}, 9000000000000000000, i), i/100, IF(i%2, '测试', NULL) FROM n""")
        yield cur, password


@contextmanager
def process(directory, name, *args, policy=None):
    env = dict(os.environ)
    for key in ("FLOWRA_SOURCE_POLICY", "FLOWRA_TEST_PASSWORD_FILE"):
        env.pop(key, None)
    if policy:
        env["FLOWRA_SOURCE_POLICY"] = str(policy)
    child = subprocess.Popen([binary(name), *args], cwd=directory, env=env,
                             stdout=subprocess.DEVNULL)
    try:
        yield child
    finally:
        if child.poll() is None:
            child.terminate()
        child.wait(timeout=5)


def spec(op, table="", profile="reader", **params):
    return dict(plugin=PLUGIN, operation=op, config=dict(profile=profile, table=table),
                input=params, placement=dict(mode="required", workerIds=["worker-a"]))


def test_cdc(cur, stage, submit, finish, invoke, cli, status, reader_holds_table):
    def job(cursor, snapshot_id="live", table="orders", follow=0):
        request = spec("snapshot", table, snapshotId=snapshot_id)
        request["config"].update(cdc=cursor, follow_seconds=follow)
        return request

    def position_reads():
        cur.execute("SHOW GLOBAL STATUS LIKE 'Com_show_master_status'")
        return int(cur.fetchone()[1])

    def head():
        cur.execute("SHOW MASTER STATUS")
        name, offset, *_ = cur.fetchone()
        return dict(file=name, offset=offset)

    def preview(handle):
        return invoke("jobs.preview", dict(job(handle), operation="discover", input={}))

    def write(i):
        cur.execute("BEGIN")
        cur.execute("UPDATE orders SET id=%s WHERE id=%s", (-100 - i, 10000 + i))
        cur.execute("UPDATE orders SET amount=%s, note=NULL WHERE id=%s", (-i, 20001 + i))
        cur.execute("INSERT INTO orders VALUES(%s, 1.25, '新增')", (5000000 + i,))
        cur.execute("DELETE FROM orders WHERE id=%s", (30000 + i,))
        cur.execute("INSERT INTO empty_table VALUES(%s)", (i,))
        cur.execute("COMMIT")

    def journal(batch, covered=False):
        with closing(sqlite3.connect(stage)) as db:
            params = (batch["handle"], covered)
            commits = db.execute("""SELECT tx,file,offset,xid,changes FROM cdc_commits
                                    WHERE handle=? AND covered=? ORDER BY tx""", params).fetchall()
            result = []
            for index, (tx, file, offset, xid, count) in enumerate(commits):
                assert tx == index and int(xid) > 0
                changes = db.execute("""SELECT seq,data FROM cdc_changes
                                        WHERE handle=? AND covered=? AND tx=? ORDER BY seq""",
                                     (*params, tx)).fetchall()
                assert [n for n, _ in changes] == list(range(count))
                result.append((dict(file=file, offset=offset), [json.loads(b) for _, b in changes]))
            return result

    def assert_rows(base, *batches):
        with closing(sqlite3.connect(stage)) as db:
            rows = {int(pk): (shard, json.loads(data)) for pk, shard, data in db.execute(
                "SELECT pk,shard,data FROM cdc_rows WHERE handle=?", (base["handle"],))}
            assert len(rows) == base["base"]["rowCount"]
            for batch in (base, *batches):
                for _, changes in journal(batch):
                    for change in changes:
                        if before := change["before"]:
                            assert rows.pop(before[1]["id"]) == tuple(before)
                        if after := change["after"]:
                            assert after[1]["id"] not in rows
                            rows[after[1]["id"]] = tuple(after)
            cur.execute("SELECT id, amount, note FROM orders")
            for pk, amount, note in cur:
                shard = bisect_right(cuts, pk)
                assert rows.pop(pk) == (shard, dict(id=pk, amount=str(amount) if amount is not None
                                                    else None, note=note)), pk
            assert not rows

    cur.execute("SELECT id FROM orders ORDER BY id")
    cuts = [pk for i, (pk,) in enumerate(cur) if i and i % 1000 == 0]
    initial = job("start", follow=2)
    plugin = cli("resources", "get", "plugin", PLUGIN["id"] + "@" + PLUGIN["version"])["resource"]
    assert [field["key"] for field in plugin["form"]["fields"]][-2:] == ["cdc", "follow_seconds"]
    invoke("jobs.preview", initial, error="unsupported_operation")
    cli("--identity", "viewer", "invoke", "jobs.submit", "--request-id", "denied-cdc",
        data=dict(initial, jobId="denied-cdc"), error="permission_denied")
    finish(submit("invalid-cdc", job("../bad")), "invalid_cdc_cursor")
    finish(submit("invalid-follow", job("start", follow=11)), "invalid_follow_seconds")
    finish(submit("missing-cdc", job("0" * 32)), "cdc_cursor_missing")
    empty = finish(submit("cdc-empty", job("start", "blank", "empty_table")))["snapshot"]
    assert empty["base"]["rowCount"] == empty["changes"] == 0
    # Ensure cancellation happens between the plan commit and publication.
    interrupted = submit("cdc-interrupt", initial)
    with closing(sqlite3.connect(stage)) as db:
        plan = wait(lambda: db.execute("SELECT digest FROM plans WHERE id='live'").fetchone())
        invoke("jobs.cancel", {"runId": interrupted["run_id"]})
        wait(lambda: status(interrupted)["state"] == "Cancelled")
        assert db.execute("SELECT count(*) FROM cdc_batches").fetchone() == (1,)
        assert not db.execute("SELECT 1 FROM cdc_rows").fetchone()
    with closing(sqlite3.connect(stage)) as gate:
        gate.execute("BEGIN IMMEDIATE")
        first = submit("cdc-start", initial)
        wait(reader_holds_table)
        reads = position_reads()
        write(0)
        gate.rollback()
    for i in range(1, 16):
        write(i)
        time.sleep(.015)
    cur.execute("BEGIN")
    cur.execute("DELETE FROM orders WHERE id=1")
    cur.execute("ROLLBACK")
    # High and first tail head are both fixed. These writes must be consumed
    # by the live subscription, never folded into the snapshot.
    wait(lambda: position_reads() >= reads + 2)
    write(16)
    live_position = head()
    base = finish(first)["snapshot"]
    assert base["planDigest"] == plan[0] and base["parent"] is None
    assert base["base"]["low"] != base["base"]["high"] == base["start"]
    assert base["base"]["merged"] == {"transactions": 16, "changes": 64}, base
    merged = journal(base, True)
    assert len(merged) == 16
    for i, (_, changes) in enumerate(merged):
        assert len(changes) == 4
        assert changes[0]["before"][0] == 10 and changes[0]["after"][0] == 0
        assert changes[0]["after"][1]["id"] == -100 - i
        assert changes[2]["before"] is None and changes[3]["after"] is None
    assert base["position"] == head() == live_position
    assert base["transactions"] == 1 and base["changes"] == 4
    assert [pos for pos, _ in journal(base)] == [live_position]
    assert_rows(base)
    resume = job(base["handle"])
    preflight = finish(preview(base["handle"]))["preflight"]
    assert preflight["resume"] == base["position"]
    assert preflight["rowMetadata"] == "FULL" and preflight["checksum"] == "CRC32"
    finish(submit("mismatch", job(base["handle"], "other")), "cdc_cursor_mismatch")
    write(17)
    pos1 = head()
    cur.execute("FLUSH BINARY LOGS")
    write(18)
    pos2 = head()
    assert pos1["file"] != pos2["file"]
    delta = finish(submit("cdc-continue", resume))["snapshot"]
    assert delta["parent"] == base["handle"] and delta["base"] == base["base"]
    assert delta["start"] == base["position"] and delta["position"] == pos2
    assert delta["transactions"] == 2 and delta["changes"] == 8
    assert [pos for pos, _ in journal(delta)] == [pos1, pos2]
    assert_rows(base, delta)
    retry = finish(submit("cdc-replay", resume))["snapshot"]
    assert retry["handle"] != delta["handle"] and journal(retry) == journal(delta)
    idle = finish(submit("cdc-idle", job(delta["handle"])))["snapshot"]
    assert idle["position"] == pos2 and idle["transactions"] == idle["changes"] == 0
    # A session can override FULL even if global preflight still succeeds.
    write(19)
    cur.execute("SET SESSION binlog_row_image='MINIMAL'")
    try:
        cur.execute("UPDATE orders SET amount=3 WHERE id=1")
    finally:
        cur.execute("SET SESSION binlog_row_image='FULL'")
    finish(submit("cdc-partial", job(idle["handle"])), "incomplete_row_image")
    cur.execute("PURGE BINARY LOGS TO %s", (pos2["file"],))
    finish(submit("cdc-gap", resume), "binlog_gap")
    finish(preview(base["handle"]), "binlog_gap")
    with closing(sqlite3.connect(stage)) as db:
        assert db.execute("SELECT count(*) FROM cdc_batches").fetchone() == (5,)
        assert db.execute("SELECT count(*) FROM cdc_commits").fetchone() == (21,)
        db.execute("UPDATE cdc_batches SET body=? WHERE handle=?", (b"{}", retry["handle"]))
        db.commit()
    finish(submit("cdc-corrupt", job(retry["handle"])), "cdc_cursor_corrupt")
    cur.execute("CREATE TABLE child(id INT PRIMARY KEY, parent BIGINT, "
                "FOREIGN KEY(parent) REFERENCES orders(id) ON DELETE CASCADE)")
    finish(submit("cdc-fk", job("start", "child", "child")), "foreign_key_unsupported")
    cur.execute("DROP TABLE child")
    cur.execute("ALTER TABLE orders ADD COLUMN added INT")
    finish(submit("cdc-ddl", job(idle["handle"])), "plan_mismatch")
    print("F11 OK", base["base"]["rowCount"], "rows, 19 transactions, 76 changes", flush=True)


def main(directory):
    cluster = directory / "run/cluster"
    subprocess.run([binary("examples/dev_cluster")], cwd=directory, check=True)
    address = f"127.0.0.1:{port()}"
    for path in cluster.glob("*.json"):
        config = json.loads(path.read_text())
        config["control"]["address"] = address
        path.write_text(json.dumps(config))
    with database(directory) as (cur, password), ExitStack() as stack:
        def start(role, node, policy=None):
            return stack.enter_context(process(directory, "flowra-" + role, "--config",
                                               cluster / (node + ".json"), policy=policy))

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
                assert current["state"] == "Failed" and error in current["error"]["message"], current
                return
            assert current["state"] == "Completed", current
            assert current["assignments"][0]["worker"] == "worker-a"
            return current["result"]

        def submit(name, data):
            return invoke("jobs.submit", dict(data, jobId=name))

        start("coordinator", "coordinator")
        wait(lambda: cli("capabilities", ready=True))
        pin = invoke("plugins.install", {"path": str(PACKAGE)})["plugin"]
        sha = hashlib.sha256((PACKAGE / "plugin.py").read_bytes()).hexdigest()
        assert pin["digest"] == sha and pin["permissions"] == ["python-source-v1"]
        # The trusted fixture deliberately crashes, exceeds the reply cap, or
        # emits a wrong envelope. Installing it must not run it.
        bad = directory / "fault"
        bad.mkdir()
        (bad / "plugin.toml").write_text(
            (PACKAGE / "plugin.toml").read_text(encoding="utf8")
            .replace(PLUGIN["id"], "org.test.fault").replace("MySQL 一致快照", "进程故障测试"),
            encoding="utf8")
        (bad / "schema.json").write_bytes((PACKAGE / "schema.json").read_bytes())
        (bad / "plugin.py").write_text("""import json, os, sys
assert "FLOWRA_SOURCE_POLICY" not in os.environ
mode = json.load(sys.stdin.buffer)["config"]["profile"]
if mode == "crash":
    sys.exit(9)
if mode == "oversize":
    print("x" * 9000)
else:
    print(json.dumps(dict(apiVersion="v0", ok=True, result={})))
""")
        bad_pin = invoke("plugins.install", {"path": str(bad)})["plugin"]
        policy = directory / "policy.json"
        policy.write_text(json.dumps([
            dict(plugin={k: artifact[k] for k in ("id", "version", "digest")},
                 python=sys.executable, profiles=str(directory / "profiles.json"))
            for artifact in (pin, bad_pin)]))
        # A worker with the same package but a different authorized digest
        # cannot advertise the source or take a pending job.
        wrong = directory / "wrong.json"
        wrong.write_text(policy.read_text().replace(sha, "0" * 64)
                         .replace(bad_pin["digest"], "0" * 64))
        start("worker", "worker-b", wrong)
        def registered():
            return cli("resources", "list", "node")["items"]
        nodes = wait(registered)
        assert nodes[0]["id"] == "worker-b" and not nodes[0]["resources"].get("plugins")
        discover = spec("discover")
        cli("--identity", "viewer", "invoke", "jobs.preview", "--request-id", "denied",
            data=discover, error="permission_denied")
        snapshot = spec("snapshot", "orders", snapshotId="stable")
        invoke("jobs.preview", snapshot, error="unsupported_operation")
        invoke("jobs.submit", dict(snapshot, jobId="unbound", placement={"mode": "auto"}),
               error="snapshot_worker_required")
        pending = submit("tables", discover)
        assert status(pending)["state"] == "Pending"
        start("worker", "worker-a", policy)
        catalog = finish(pending)
        assert status(pending)["generation"] == 1
        for mode, code in (("crash", "source_process_failed"), ("oversize", "response_too_large"),
                           ("version", "invalid_response")):
            bad_spec = dict(spec("discover", profile=mode),
                            plugin=dict(id=bad_pin["id"], version=bad_pin["version"]))
            broken = submit(mode, bad_spec)
            wait(lambda: status(broken)["state"] == "Failed")
            assert status(broken)["error"]["code"] == code, status(broken)
        invoke("plugins.disable", {"id": bad_pin["id"], "version": bad_pin["version"]})
        assert catalog["tables"] == ["empty_table", "no_key", "orders"]
        info = catalog["preflight"]
        assert info["format"] == "ROW" and info["rowImage"] == "FULL"
        assert info["timeZone"] == "+00:00" and info["retentionSeconds"] >= 3600
        print("MySQL", info["version"], flush=True)
        finish(submit("unknown", spec("discover", profile="absent")), "profile_unavailable")
        schema = finish(submit("schema", spec("discover", "orders")))
        assert [col["name"] for col in schema["schema"] if col["primary"]] == ["id"]
        preview = finish(invoke("jobs.preview", spec("read", "orders", limit=2)))
        assert preview["records"] == [{"id": 0, "amount": "0.00", "note": None},
                                      {"id": 1, "amount": "0.01", "note": "测试"}]
        assert preview["next"] == "1" and not preview["done"]
        tail = finish(submit("tail", spec("read", "orders", after=str(ROWS - 2))))
        assert tail["done"] and tail["next"] is None and tail["records"][0]["id"] == 9000000000000000000
        finish(submit("limited", spec("discover", profile="limited")), "replication_grants_required")
        finish(submit("key", spec("discover", "no_key")), "primary_key_required")
        finish(submit("bad-id", spec("read", "orders;DROP")), "invalid_identifier")
        finish(submit("limit", spec("read", "orders", limit=21)), "invalid_preview_limit")
        for variable, value, code in (("binlog_row_image", "MINIMAL", "incomplete_row_image"),
                                      ("binlog_expire_logs_seconds", 300, "retention_too_short")):
            cur.execute(f"SELECT @@global.{variable}")
            original = cur.fetchone()[0]
            try:
                cur.execute(f"SET GLOBAL {variable}=%s", (value,))
                finish(submit(variable, discover), code)
            finally:
                cur.execute(f"SET GLOBAL {variable}=%s", (original,))
        empty = finish(submit("empty", spec("snapshot", "empty_table", snapshotId="empty")))
        assert empty["snapshot"]["rowCount"] == 0 and empty["snapshot"]["shardCount"] == 1
        stage = directory / "snapshots.sqlite"
        interrupted = submit("interrupt", snapshot)

        def plan():
            with closing(sqlite3.connect(stage, timeout=.1)) as db:
                return db.execute("SELECT body,digest FROM plans WHERE id='stable'").fetchone()

        body, checksum = wait(plan)
        cuts = json.loads(body)["cuts"]
        assert cuts == list(range(1000, ROWS, 1000))
        invoke("jobs.cancel", {"runId": interrupted["run_id"]})
        wait(lambda: status(interrupted)["state"] == "Cancelled")
        with closing(sqlite3.connect(stage)) as db:
            assert db.execute("SELECT COUNT(*) FROM snapshots").fetchone() == (1,)
            assert not db.execute("SELECT 1 FROM shards").fetchone()
        cur.execute("INSERT INTO orders VALUES(-1,NULL,'extra')")
        # A cancelled SQLite writer may leave a journal. Synchronize on the
        # real MySQL read transaction, holding back staging until DML commits.
        with closing(sqlite3.connect(stage)) as gate:
            gate.execute("BEGIN IMMEDIATE")
            retry = submit("retry", snapshot)

            def reader_holds_table():
                cur.execute("""SELECT 1 FROM performance_schema.metadata_locks
                               WHERE OBJECT_SCHEMA=DATABASE() AND OBJECT_NAME='orders'
                               AND LOCK_TYPE='SHARED_READ' AND LOCK_STATUS='GRANTED'""")
                return cur.fetchone()

            wait(reader_holds_table)
            cur.execute("UPDATE orders SET id=-10 WHERE id=7000")
            cur.execute("UPDATE orders SET amount=99 WHERE id=9000")
            cur.execute("DELETE FROM orders WHERE id=5000")
            cur.execute("INSERT INTO orders VALUES(4000000, 12, NULL)")
            gate.rollback()
        meta = finish(retry)["snapshot"]
        assert meta["planDigest"] == checksum and plan() == (body, checksum)
        assert meta["rowCount"] == ROWS + 1 and meta["shardCount"] == len(cuts) + 1
        assert meta["low"] != meta["high"]
        with closing(sqlite3.connect(stage)) as db:
            pages = db.execute("SELECT data FROM shards WHERE handle=? ORDER BY seq", (meta["handle"],))
            records = (json.loads(line) for (data,) in pages for line in data.splitlines())
            assert next(records) == [0, {"id": -1, "note": "extra", "amount": None}]
            for i in range(ROWS):
                pk = i if i < ROWS - 1 else 9000000000000000000
                assert next(records) == [i // 1000, {"id": pk, "amount": f"{i//100}.{i%100:02}",
                                                      "note": "测试" if i % 2 else None}], i
            assert next(records, None) is None
        assert status(retry)["generation"] == 1
        if os.environ.get("FLOWRA_F10_BROWSER"):
            url = f"127.0.0.1:{port()}"
            stack.enter_context(process(directory, "flowra-studio", "--config",
                                        cluster / "coordinator.json", "--listen", url))
            subprocess.run(["node", ROOT / "studio-e2e/f10.mjs", "http://" + url], check=True)
        test_cdc(cur, stage, submit, finish, invoke, cli, status, reader_holds_table)
        finish(submit("changed", snapshot), "plan_mismatch")
        print("F10 OK", meta["rowCount"], "rows", meta["shardCount"], "shards")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="flowra-f10-") as temp:
        main(Path(temp))
