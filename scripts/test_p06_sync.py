#!/usr/bin/env python3
"""Disposable local-only P06a fixture. Both connectors and all nodes are Rust."""
import hashlib
import json
import os
from pathlib import Path
import platform
import secrets
import shutil
import signal
import subprocess
import time
import tomllib

import test_p02b_shared_storage as cluster
from test_p05_mysql_sink import BIN, ROOT, p04, with_services


def exercise(env, sql):
    cluster.BIN = BIN
    root = Path(env["FLOWRA_NATIVE_PROFILES"]).parent
    profile = json.loads((root / "profiles.json").read_text())["profiles"]["source"]
    metadata = dict(profile["state"], user="flowra")
    del metadata["user_secret"], metadata["migrate"]
    storage = dict(metadata=metadata, objects=dict(profile["objects"], backend="s3"),
                   vault="vault.json", vault_key_file="vault.key", migrate=True)
    token = secrets.token_hex(32)
    (root / "admin.token").write_text(token)
    pki = root / "nodes-pki"
    p04.security(["pki-init", str(pki), "--name", "Flowra P06 fixture", "--validity-days", "2"])
    address = f"127.0.0.1:{cluster.free_port()}"
    peer = {"coordinator": "worker-a", "worker-a": "coordinator"}
    endpoints = {}
    paths = {}
    for name, other in peer.items():
        role = "coordinator" if name == "coordinator" else "worker"
        p04.security(["pki-issue", str(pki), "--node", name, "--role", role,
                      "--dns", name + ".internal", "--ip", "127.0.0.1", "--validity-days", "2"])
        endpoints[name] = cluster.free_port()
        control = dict(address=address, ca="nodes-pki/ca-bundle.pem",
                       certificate=f"nodes-pki/nodes/{name}.der", key=f"nodes-pki/nodes/{name}.key",
                       revocations="nodes-pki/pki.json", plugins=name + "-plugins")
        if role == "coordinator":
            control.update(workers={other: f"nodes-pki/nodes/{other}.trust.pem"}, job_store="jobs.sqlite")
        else:
            control.update(server_name=other + ".internal", server_id=other,
                           native_policy="policy.json",
                           resources=dict(slots=2, capabilities=["plugin"], pool="default",
                                          labels={}, cpuMillis=4000, memoryMiB=2048))
        management = dict(address=f"127.0.0.1:{endpoints[name]}", store=name + ".sqlite",
                          checkpointDir="checkpoints", discovery=name + ".management.json",
                          identities={"admin": {"role": "admin", "tokenFile": "admin.token"}})
        config = dict(role=role, node_id=name, mode="development", control=control,
                      storage=dict(storage, cache_dir=name + "-cache"), management=management)
        paths[name] = root / (name + ".json")
        paths[name].write_text(json.dumps(config))

    processes = []

    def start(name):
        role = "coordinator" if name == "coordinator" else "worker"
        log = root / f"{name}-{len(processes)}.log"
        with log.open("wb") as output:
            process = subprocess.Popen([BIN / ("flowra-" + role), "--config", paths[name]],
                                       cwd=root, env=env, stdout=output, stderr=subprocess.STDOUT)
        processes.append(process)
        for _ in range(300):
            if process.poll() is not None:
                raise RuntimeError(f"{name} exited: {log.read_text()[-600:]}")
            try:
                with cluster.socket.create_connection(("127.0.0.1", endpoints[name]), timeout=.1):
                    return process
            except OSError:
                time.sleep(.1)
        raise RuntimeError(f"{name} unavailable")

    config = paths["coordinator"]
    task = {"syncId": "p06-orders"}

    def invoke(action, **params):
        return cluster.ok_invoke(config, "syncs." + action, dict(task, **params))

    def read(kind="sync", key=task["syncId"]):
        return cluster.ok_call(config, ["resources", "get", kind, key])["resource"]

    def wait(predicate):
        for _ in range(120):
            record = read()
            if predicate(record):
                return record
            if record["status"] == "failed":
                raise AssertionError(record["progress"]["lastError"])
            time.sleep(.25)
        raise AssertionError(record["diagnostics"])

    try:
        for side in ("source", "target"):
            sql(side, "CREATE TABLE orders(id BIGINT PRIMARY KEY, label VARCHAR(50) NOT NULL) ENGINE=InnoDB")
        sql("source", "INSERT INTO orders VALUES(1,'old'),(2,'remove')")
        sql("target", "INSERT INTO orders VALUES(9,'extra')")
        first = start("coordinator")
        grants, plugins = [], {}
        for side in ("source", "sink"):
            package = root / side
            shutil.copytree(ROOT / f"connectors/mysql-{side}-rust", package)
            binary = BIN / ("flowra-mysql-" + side)
            digest = hashlib.sha256(binary.read_bytes()).hexdigest()
            shutil.copy2(binary, package / "plugin.bin")
            manifest = tomllib.loads((package / "plugin.toml").read_text())["plugin"]
            plugins[side] = {k: manifest[k] for k in ("id", "version")}
            grants.append(dict(artifact=dict(plugins[side], digest=digest),
                               permission=f"rust-{side}-v1", platform="linux-" + platform.machine()))
            cluster.ok_invoke(config, "plugins.install", {"path": str(package)})
        (root / "policy.json").write_text(json.dumps(grants))
        start("worker-a")
        cluster.wait_for(lambda: cluster.ok_call(config, ["resources", "list", "node"])["items"],
                         20, "Worker registration")
        invoke("save", workerId="worker-a", table="orders", pollIntervalMs=2000,
               source=dict(plugin=plugins["source"], config={"profile": "source"}),
               target=dict(plugin=plugins["sink"], config={"profile": "target"}))
        invoke("test")
        checked = wait(lambda r: all(r["checks"][side]["state"] != "pending"
                                     for side in ("source", "target")))
        for side in ("source", "target"):
            assert checked["checks"][side]["state"] == "ok", checked["checks"][side]
        ready = invoke("save", expectedRevision=1, mapping={"confirmed": True})
        assert ready["wizard"]["readyToStart"], ready["wizard"]["blockers"]

        # Freeze only our Coordinator during a real Worker transaction. A
        # separate MySQL client proves COMMIT happened before the SIGKILL.
        sql("target", "CREATE TRIGGER delay_once BEFORE INSERT ON orders FOR EACH ROW DO SLEEP(1)")
        invoke("start")
        cluster.wait_for(lambda: sql("target", "SELECT COUNT(*) FROM information_schema.processlist "
                                    "WHERE STATE='User sleep'") != "0", 25, "sink in transaction")
        first.send_signal(signal.SIGSTOP)
        cluster.wait_for(lambda: sql("target", "SELECT COUNT(*) FROM _flowra_sink_batches") == "1",
                         10, "visible sink commit")
        first.kill()
        first.wait(timeout=10)
        sql("target", "DROP TRIGGER delay_once")
        start("coordinator")
        run_id = "sync-p06-orders-g1"
        restored = wait(lambda r: r["progress"]["applied"]["seq"] >= 1)
        cp = read("checkpoint", run_id + "@1")
        assert cp["decision"] == "commit" and cp["outputHandles"][0]["state"] == "committed"
        assert cp["manifest"]["positions"][0]["position"]["handle"] == cp["outputHandles"][0]["descriptor"]["batch"]
        assert restored["progress"]["checkpoint"]["runId"] == run_id
        assert sql("target", "SELECT id,label FROM orders ORDER BY id") == "1\told\n2\tremove"
        sql("source", "START TRANSACTION; UPDATE orders SET label='new' WHERE id=1; "
            "DELETE FROM orders WHERE id=2; INSERT INTO orders VALUES(3,'added'); COMMIT")
        wait(lambda r: r["progress"]["incremental"]["changes"] >= 3)
        invoke("pause")
        wait(lambda r: r["status"] == "paused")
        # Force a rolled-back output, then retry that exact decision.
        sql("target", "CREATE TRIGGER fail_write BEFORE INSERT ON orders FOR EACH ROW "
            "SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture failure'")
        sql("source", "INSERT INTO orders VALUES(4,'retry')")
        invoke("resume")
        failed = wait(lambda r: r["status"] == "failed")
        blocked = failed["progress"]["checkpoint"]
        assert blocked["pendingOutput"]
        key = f"{run_id}@{blocked['checkpointId']}"
        before = read("checkpoint", key)
        assert before["decision"] == "commit" and before["outputHandles"][0]["state"] == "commit_pending"
        assert sql("target", "SELECT COUNT(*) FROM orders WHERE id=4") == "0"
        sql("target", "DROP TRIGGER fail_write")
        invoke("resume")
        wait(lambda r: r["progress"]["incremental"]["changes"] >= 4)
        invoke("pause")
        paused = wait(lambda r: r["status"] == "paused")
        after = read("checkpoint", key)
        assert after["manifestDigest"] == before["manifestDigest"] == blocked["manifestDigest"]
        assert after["outputHandles"][0]["state"] == "committed"
        head = paused["progress"]["checkpoint"]
        assert not head["pendingOutput"] and head["checkpointId"] >= 2
        rows = "SELECT id,label FROM orders ORDER BY id"
        assert sql("target", rows) == sql("source", rows) == "1\tnew\n3\tadded\n4\tretry"
        assert sql("target", "SELECT COUNT(*),COUNT(DISTINCT handle),MAX(seq) FROM _flowra_sink_batches") == (
            "\t".join([str(head["checkpointId"])] * 3))

        # P06b: per-call timeoutMs is validated and pinned in scheduling, then
        # enforced by the Worker native host. A slow target trigger pushes the
        # base apply past 1.5s; the killed attempt must leave the pending
        # decision intact so resume retries exactly that batch.
        endpoints = dict(
            workerId="worker-a", pollIntervalMs=2000,
            source=dict(plugin=plugins["source"], config={"profile": "source"}),
            target=dict(plugin=plugins["sink"], config={"profile": "target"}))
        rejected = cluster.invoke(config, "syncs.save", dict(
            endpoints, syncId="p06-timeout", table="timeout_orders",
            scheduling={"timeoutMs": 999}), expected=2)
        assert rejected["error"]["code"] == "invalid_timeout", rejected
        assert rejected["error"]["path"] == "/scheduling/timeoutMs", rejected

        sql("source", "CREATE TABLE timeout_orders(id BIGINT PRIMARY KEY, label VARCHAR(50) NOT NULL) ENGINE=InnoDB")
        sql("source", "INSERT INTO timeout_orders VALUES(1,'first')")
        sql("target", "CREATE TABLE timeout_orders(id BIGINT PRIMARY KEY, label VARCHAR(50) NOT NULL) ENGINE=InnoDB")
        timeout_task = {"syncId": "p06-timeout"}

        def t_invoke(action, **params):
            return cluster.ok_invoke(config, "syncs." + action, dict(timeout_task, **params))

        def t_read():
            return read("sync", timeout_task["syncId"])

        def t_wait(predicate):
            for _ in range(120):
                record = t_read()
                if predicate(record):
                    return record
                if record["status"] == "failed":
                    raise AssertionError(record["progress"]["lastError"])
                time.sleep(.25)
            raise AssertionError(record["diagnostics"])

        saved = cluster.ok_invoke(config, "syncs.save", dict(
            endpoints, syncId="p06-timeout", table="timeout_orders",
            scheduling={"timeoutMs": 1500}))
        assert saved["scheduling"]["timeoutMs"] == 1500, saved["scheduling"]
        t_invoke("test")
        t_wait(lambda r: all(r["checks"][side]["state"] != "pending"
                             for side in ("source", "target")))
        t_invoke("save", expectedRevision=t_read()["revision"], mapping={"confirmed": True})
        sql("target", "CREATE TRIGGER slow_timeout BEFORE INSERT ON timeout_orders "
                      "FOR EACH ROW DO SLEEP(2)")
        t_invoke("start")
        timed_out = t_wait(lambda r: r["status"] == "failed")
        assert timed_out["progress"]["lastError"]["code"] == "sink_timeout", timed_out["progress"]["lastError"]
        blocked_timeout = timed_out["progress"]["checkpoint"]
        assert blocked_timeout["pendingOutput"], blocked_timeout
        assert sql("target", "SELECT COUNT(*) FROM timeout_orders") == "0"
        sql("target", "DROP TRIGGER slow_timeout")
        cluster.wait_for(lambda: sql("target", "SELECT COUNT(*) FROM information_schema.processlist "
                                      "WHERE STATE='User sleep'") == "0", 20, "timed-out sink connection release")
        t_invoke("resume")
        t_wait(lambda r: r["progress"]["applied"]["seq"] >= 1)
        t_invoke("pause")
        timeout_paused = t_wait(lambda r: r["status"] == "paused")
        assert not timeout_paused["progress"]["checkpoint"]["pendingOutput"]
        assert sql("target", "SELECT id,label FROM timeout_orders") == "1\tfirst"

        print(json.dumps({"recovered": True, "retried": True, "checkpoints": head["checkpointId"], "rows": 3,
                          "changes": paused["progress"]["incremental"]["changes"],
                          "timeoutMs": 1500, "timeoutCode": "sink_timeout",
                          "timeoutCheckpointId": blocked_timeout["checkpointId"], "timeoutRetried": True}))
    finally:
        for process in reversed(processes):
            if process.poll() is None:
                process.kill()
            process.wait(timeout=10)


if __name__ == "__main__":
    if not os.environ.get("FLOWRA_CGROUP_ROOT"):
        raise SystemExit("requires an isolated delegated cgroup v2 subtree")
    with_services(exercise, expose_test_sql=True)
