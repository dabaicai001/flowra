"""F10 real local MySQL 8.0 fixture. Use only a disposable server."""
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
PLUGIN = {"id": "org.flowra.mysql.snapshot", "version": "0.1.0"}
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
        cur.execute("ALTER TABLE orders ADD COLUMN extra INT")
        finish(submit("changed", snapshot), "plan_mismatch")
        if os.environ.get("FLOWRA_F10_BROWSER"):
            url = f"127.0.0.1:{port()}"
            stack.enter_context(process(directory, "flowra-studio", "--config",
                                        cluster / "coordinator.json", "--listen", url))
            subprocess.run(["node", ROOT / "studio-e2e/f10.mjs", "http://" + url], check=True)
        print("F10 OK", meta["rowCount"], "rows", meta["shardCount"], "shards")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="flowra-f10-") as temp:
        main(Path(temp))
