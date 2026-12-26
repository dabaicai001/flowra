#!/usr/bin/env python3
"""Disposable local-only P06 fixture. Both connectors and all nodes are Rust."""
import hashlib
import getpass
import json
import os
from pathlib import Path
import platform
import secrets
import shutil
import signal
import struct
import subprocess
import threading
import time
import tomllib
from datetime import datetime

import test_p02b_shared_storage as cluster
from test_p05_mysql_sink import BIN, ROOT, p04, with_services


def browser_command():
    """Resolve Node/Playwright for the optional real-browser P06c check."""
    script = ROOT / "studio-e2e" / "p06.mjs"
    env = dict(os.environ)
    node = shutil.which("node")
    if node is None and Path("/mnt/c/nvm4w/nodejs/node.exe").exists():
        # Local WSL fixture: use the Windows host's Node/Chrome while the real
        # services and Studio run inside the delegated Linux environment.
        node = "/mnt/c/nvm4w/nodejs/node.exe"
        script = Path(subprocess.check_output(["wslpath", "-w", str(script)], text=True).strip())
        if env.get("FLOWRA_P06_WSL_FORWARD") == "yes":
            env["FLOWRA_P06_WSL_USER"] = getpass.getuser()
        # WSL interop only forwards selected variables to Windows processes.
        forwarded = [part for part in env.get("WSLENV", "").split(":") if part]
        for key in ("FLOWRA_P06_SYNC_SCREENSHOT", "FLOWRA_P06_PENDING_SCREENSHOT",
                    "FLOWRA_P06_RECOVERED_SCREENSHOT", "FLOWRA_P06_WSL_FORWARD",
                    "FLOWRA_P06_WSL_USER", "WSL_DISTRO_NAME", "CHROME_PATH"):
            if key in env and not any(part.split("/")[0] == key for part in forwarded):
                forwarded.append(key + ("/pw" if key.endswith("_SCREENSHOT") else "/w"))
        if forwarded:
            env["WSLENV"] = ":".join(forwarded)
    if node is None:
        raise RuntimeError(
            "FLOWRA_P06_BROWSER=yes requires node, Playwright and Chromium "
            "(npm ci --prefix studio-e2e; npx playwright install chromium)"
        )
    return [node, str(script)], env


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
    p07_enabled = os.environ.get("FLOWRA_P07_MULTI") == "yes"
    peer = {"coordinator": "worker-a", "worker-a": "coordinator"}
    if p07_enabled:
        peer["worker-b"] = "coordinator"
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
            workers = {"worker-a": "nodes-pki/nodes/worker-a.trust.pem"}
            if p07_enabled:
                workers["worker-b"] = "nodes-pki/nodes/worker-b.trust.pem"
            control.update(workers=workers, job_store="jobs.sqlite")
        else:
            control.update(server_name=other + ".internal", server_id=other,
                           native_policy="policy.json",
                           resources=dict(slots=2, capabilities=["plugin"], pool="default",
                                          labels=({"zone": "east"} if name == "worker-a" else
                                                  {"zone": "west"} if p07_enabled else {}),
                                          cpuMillis=4000, memoryMiB=2048))
        management = dict(address=f"127.0.0.1:{endpoints[name]}", store=name + ".sqlite",
                          checkpointDir="checkpoints", discovery=name + ".management.json",
                          identities={"admin": {"role": "admin", "tokenFile": "admin.token"}})
        if name == "coordinator" and os.environ.get("FLOWRA_P08_CONTROL") == "yes":
            management.update(apiWorkers=4, apiQueue=2, requestTimeoutMs=1000, syncTickMs=50)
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

    def start_studio():
        port = cluster.free_port()
        log = root / f"studio-{len(processes)}.log"
        with log.open("wb") as output:
            process = subprocess.Popen(
                [str(BIN / "flowra-studio"), "--development", "--config", str(paths["coordinator"]),
                 "--listen", f"127.0.0.1:{port}"],
                cwd=root, env=env, stdout=output, stderr=subprocess.STDOUT)
        processes.append(process)
        for _ in range(200):
            if process.poll() is not None:
                raise RuntimeError(f"studio exited: {log.read_text()[-600:]}")
            try:
                with cluster.socket.create_connection(("127.0.0.1", port), timeout=.1):
                    return port
            except OSError:
                time.sleep(.1)
        raise RuntimeError("studio unavailable")

    config = paths["coordinator"]
    task = {"syncId": "p06-orders"}

    def invoke(action, **params):
        return cluster.ok_invoke(config, "syncs." + action, dict(task, **params))

    def read(kind="sync", key=task["syncId"]):
        return cluster.ok_call(config, ["resources", "get", kind, key])["resource"]

    def native_sink(operation, batch, fence):
        """Call the real target plugin with an explicit managed-sync fence."""
        child_env = {
            key: env[key]
            for key in ("FLOWRA_NATIVE_PROFILES", "FLOWRA_VAULT", "FLOWRA_VAULT_KEY_FILE")
        }
        if fence is not None:
            child_env["FLOWRA_NATIVE_SYNC_FENCE"] = json.dumps(fence, separators=(",", ":"))
        frame = json.dumps({
            "apiVersion": "native-v1",
            "id": 1,
            "operation": operation,
            "config": {"profile": "target", "schema_policy": "block"},
            "input": {"batch": batch},
        }, separators=(",", ":")).encode()
        done = subprocess.run(
            [str(BIN / "flowra-mysql-sink")],
            input=struct.pack(">I", len(frame)) + frame,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=child_env,
            timeout=30,
            check=True,
        )
        raw = done.stdout
        assert len(raw) >= 4, done.stderr
        length = struct.unpack(">I", raw[:4])[0]
        assert 0 < length <= 4194304 and len(raw) == length + 4, len(raw)
        return json.loads(raw[4:])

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
        sql("source", "CREATE TABLE ui_orders(id BIGINT PRIMARY KEY, label VARCHAR(50) NOT NULL) ENGINE=InnoDB")
        sql("target", "CREATE TABLE ui_orders(id BIGINT PRIMARY KEY, label VARCHAR(50) NOT NULL) ENGINE=InnoDB")
        sql("source", "INSERT INTO ui_orders VALUES(1,'one'),(2,'two')")
        sql("target", "INSERT INTO ui_orders VALUES(9,'extra')")
        if os.environ.get("FLOWRA_P06_BROWSER") == "yes":
            for table in ("ui_group_a", "ui_group_b"):
                for side in ("source", "target"):
                    sql(side, f"CREATE TABLE {table} LIKE ui_orders")
                sql("source", f"INSERT INTO {table} VALUES(1,'one'),(2,'two'),(3,'three')")
        for side in ("source", "target"):
            sql(side, "CREATE TABLE snap_fault(id BIGINT PRIMARY KEY, payload VARCHAR(64) NOT NULL) ENGINE=InnoDB")
            sql(side, "CREATE TABLE ddl_orders(id BIGINT PRIMARY KEY, label VARCHAR(40) NOT NULL) ENGINE=InnoDB")
            sql(side, "CREATE TABLE soak_orders(id BIGINT PRIMARY KEY, label VARCHAR(64) NOT NULL) ENGINE=InnoDB")
        sql("source", "SET SESSION cte_max_recursion_depth = 200000; "
                      "INSERT INTO snap_fault(id, payload) WITH RECURSIVE seq(id) AS "
                      "(SELECT 1 UNION ALL SELECT id + 1 FROM seq WHERE id < 120000) "
                      "SELECT id, CONCAT('row-', id) FROM seq")
        sql("source", "INSERT INTO ddl_orders VALUES(1,'one'),(2,'two'),(3,'three')")
        sql("source", "INSERT INTO soak_orders VALUES(1,'one'),(2,'two'),(3,'three'),(4,'four'),"
                      "(5,'five'),(50,'fifty')")
        if p07_enabled:
            for table in ("p07_orders", "p07_invoices", "p07_constrained"):
                for side in ("source", "target"):
                    sql(side, f"CREATE TABLE {table}(id BIGINT PRIMARY KEY, label VARCHAR(40) NOT NULL) ENGINE=InnoDB")
            for table, count in (("p07_orders", 300), ("p07_invoices", 300), ("p07_constrained", 20)):
                sql("source",
                    "SET SESSION cte_max_recursion_depth = 1000; "
                    f"INSERT INTO {table}(id, label) WITH RECURSIVE seq(id) AS "
                    f"(SELECT 1 UNION ALL SELECT id + 1 FROM seq WHERE id < {count}) "
                    "SELECT id, CONCAT('base-', id) FROM seq")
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
        worker = start("worker-a")
        worker_b = start("worker-b") if p07_enabled else None
        cluster.wait_for(lambda: len(cluster.ok_call(config, ["resources", "list", "node"])["items"])
                         >= (2 if p07_enabled else 1),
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
        second = start("coordinator")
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

        # P06d: advance only the durable assignment seen by the Worker. The
        # Coordinator still sends generation 1 for this retry. No MySQL
        # trigger remains to prevent an unfenced write.
        ledger_before = sql("target", "SELECT COUNT(*) FROM _flowra_sink_batches")
        sql("metadata", """
            CREATE FUNCTION advance_assignment() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
              IF NEW.scope = 'dispatch.job' AND NEW.value->>'sync_id' = 'p06-orders'
                 AND NEW.value->'plugin'->>'operation' = 'apply'
                 AND NEW.value->>'phase' IN ('Starting','Running') THEN
                NEW.value := jsonb_set(NEW.value, '{generation}',
                                      to_jsonb((NEW.value->>'generation')::bigint + 1));
              END IF;
              RETURN NEW;
            END $$;
            CREATE TRIGGER advance_assignment BEFORE UPDATE ON flowra_runtime_records
            FOR EACH ROW EXECUTE FUNCTION advance_assignment();
        """)
        invoke("resume")
        fenced = wait(lambda r: r["status"] == "failed")
        assert fenced["progress"]["lastError"]["code"] == "stale_assignment", fenced["progress"]
        assert fenced["progress"]["checkpoint"] == blocked
        diagnosis = invoke("diagnose")
        assert any(issue["code"] == "stale_assignment" for issue in diagnosis["issues"]), diagnosis
        assert read("checkpoint", key)["outputHandles"][0]["state"] == "commit_pending"
        assert sql("target", "SELECT COUNT(*) FROM orders WHERE id=4") == "0"
        assert sql("target", "SELECT COUNT(*) FROM _flowra_sink_batches") == ledger_before
        sql("metadata", "DROP TRIGGER advance_assignment ON flowra_runtime_records; "
                        "DROP FUNCTION advance_assignment();")
        # Lose the control lease mid-transaction. The delay is longer than
        # the 3s lease but shorter than the 60s plugin call limit.
        sql("target", "CREATE TRIGGER lease_delay BEFORE INSERT ON orders FOR EACH ROW DO SLEEP(6)")
        invoke("resume")
        cluster.wait_for(lambda: sql("target", "SELECT COUNT(*) FROM information_schema.processlist "
                                    "WHERE STATE='User sleep'") != "0", 25, "lease test transaction")
        second.send_signal(signal.SIGSTOP)
        time.sleep(7)
        assert sql("target", "SELECT COUNT(*) FROM orders WHERE id=4") == "0"
        assert sql("target", "SELECT COUNT(*) FROM _flowra_sink_batches") == ledger_before
        second.kill()
        second.wait(timeout=10)
        sql("target", "DROP TRIGGER lease_delay")
        coordinator = start("coordinator")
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
        job_endpoints = dict(
            workerId="worker-a", pollIntervalMs=2000,
            source=dict(plugin=plugins["source"], config={"profile": "source"}),
            target=dict(plugin=plugins["sink"], config={"profile": "target"}))
        rejected = cluster.invoke(config, "syncs.save", dict(
            job_endpoints, syncId="p06-timeout", table="timeout_orders",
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
            job_endpoints, syncId="p06-timeout", table="timeout_orders",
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

        # P06e: target-side transactional fencing. The Worker derived this
        # durable token from the persisted sync record and injected it into
        # the native target process; an older or foreign token cannot claim
        # or commit target writes even when the batch is otherwise valid.
        fence_row = sql("target", "SELECT sync_id, generation, attempt FROM _flowra_sink_fences "
                                  "WHERE sync_id = 'p06-timeout'")
        fence_sync, fence_generation, fence_attempt = fence_row.split("\t")
        assert fence_sync == "p06-timeout", fence_row
        fence_generation, fence_attempt = int(fence_generation), int(fence_attempt)
        assert fence_generation == timeout_paused["progress"]["generation"], fence_row
        assert fence_attempt >= 2, fence_row
        timeout_handle = timeout_paused["progress"]["applied"]["lastHandle"]
        assert timeout_handle, timeout_paused["progress"]
        timeout_rows = sql("target", "SELECT id,label FROM timeout_orders ORDER BY id")
        timeout_ledger = sql(
            "target",
            "SELECT COUNT(*), COALESCE(MAX(seq), 0) FROM _flowra_sink_batches "
            "WHERE sink_id = (SELECT sink_id FROM _flowra_sink_fences "
            "WHERE sync_id = 'p06-timeout')",
        )
        stale_fence = {
            "syncId": "p06-timeout",
            "generation": fence_generation,
            "attempt": fence_attempt - 1,
        }
        for operation in ("apply", "rebase"):
            stale = native_sink(operation, timeout_handle, stale_fence)
            assert stale.get("ok") is False, stale
            assert stale["error"]["code"] == "stale_generation", (operation, stale)
        foreign = native_sink("apply", timeout_handle, {
            "syncId": "foreign-sync",
            "generation": fence_generation + 1,
            "attempt": 1,
        })
        assert foreign.get("ok") is False, foreign
        assert foreign["error"]["code"] == "sink_fence_owner_mismatch", foreign
        assert sql("target", "SELECT sync_id, generation, attempt FROM _flowra_sink_fences "
                            "WHERE sync_id = 'p06-timeout'") == fence_row
        assert sql("target", "SELECT id,label FROM timeout_orders ORDER BY id") == timeout_rows
        assert sql(
            "target",
            "SELECT COUNT(*), COALESCE(MAX(seq), 0) FROM _flowra_sink_batches "
            "WHERE sink_id = (SELECT sink_id FROM _flowra_sink_fences "
            "WHERE sync_id = 'p06-timeout')",
        ) == timeout_ledger
        advanced_fence = {
            "syncId": "p06-timeout",
            "generation": fence_generation + 1,
            "attempt": 1,
        }
        advanced = native_sink("apply", timeout_handle, advanced_fence)
        assert advanced.get("ok") is True, advanced
        assert advanced["result"]["sink"]["alreadyApplied"] is True, advanced
        assert advanced["result"]["sink"]["applied"] is False, advanced
        assert sql("target", "SELECT sync_id, generation, attempt FROM _flowra_sink_fences "
                            "WHERE sync_id = 'p06-timeout'") == (
            f"p06-timeout\t{fence_generation + 1}\t1")
        old_after_advance = native_sink("apply", timeout_handle, {
            "syncId": "p06-timeout",
            "generation": fence_generation,
            "attempt": fence_attempt,
        })
        assert old_after_advance.get("ok") is False, old_after_advance
        assert old_after_advance["error"]["code"] == "stale_generation", old_after_advance
        assert sql("target", "SELECT id,label FROM timeout_orders ORDER BY id") == timeout_rows
        assert sql(
            "target",
            "SELECT COUNT(*), COALESCE(MAX(seq), 0) FROM _flowra_sink_batches "
            "WHERE sink_id = (SELECT sink_id FROM _flowra_sink_fences "
            "WHERE sync_id = 'p06-timeout')",
        ) == timeout_ledger

        # P06f: additional process/fault matrix, DDL interruption recovery and
        # the user-approved 10-minute sustained sync gate (the >=72h gate is
        # moved to F24 unified validation and is not claimed here).
        def make_sync(sync_id):
            def call(action, **params):
                return cluster.ok_invoke(config, "syncs." + action, dict(syncId=sync_id, **params))

            def fetch():
                return read("sync", sync_id)

            def wait_for(predicate, timeout=120):
                deadline = time.time() + timeout
                current = fetch()
                while time.time() < deadline:
                    current = fetch()
                    if predicate(current):
                        return current
                    if current["status"] == "failed":
                        raise AssertionError(current["progress"]["lastError"])
                    time.sleep(0.15)
                raise AssertionError(current["diagnostics"] if current else f"no sync {sync_id}")

            return call, fetch, wait_for

        def save_confirmed(call, fetch, wait_for, settings, **extra):
            merged = dict(settings)
            merged.update(extra)
            call("save", **merged)
            call("test")
            wait_for(lambda r: all(r["checks"][side]["state"] != "pending"
                                  for side in ("source", "target")))
            return call("save", expectedRevision=fetch()["revision"], mapping={"confirmed": True})

        # 1) Kill Coordinator while the source snapshot is blocked before any
        # checkpoint decision exists; restart must redo the snapshot safely.
        snap_call, snap_read, snap_wait = make_sync("p06-snap")
        save_confirmed(snap_call, snap_read, snap_wait, job_endpoints,
                       table="snap_fault", mode="snapshot_only", pollIntervalMs=1000)
        locker = threading.Thread(
            target=lambda: sql("source", "LOCK TABLES snap_fault WRITE; SELECT SLEEP(5); UNLOCK TABLES;"),
            daemon=True,
        )
        locker.start()
        time.sleep(0.6)
        snap_call("start")
        snap_active = snap_wait(lambda r: r["status"] == "running" and r["progress"]["generation"] == 1)
        deadline = time.time() + 5
        while time.time() < deadline and snap_active["progress"].get("activeStep") != "source_base":
            snap_active = snap_read()
            time.sleep(0.05)
        assert snap_active["progress"].get("activeStep") == "source_base", snap_active["progress"]
        assert snap_active["progress"]["applied"]["seq"] == 0, snap_active["progress"]
        coordinator.kill()
        coordinator.wait(timeout=10)
        coordinator = start("coordinator")
        locker.join(timeout=15)
        snap_done = snap_wait(lambda r: r["status"] == "completed"
                              and r["progress"]["applied"]["seq"] >= 1, timeout=120)
        assert snap_done["progress"]["checkpoint"]["pendingOutput"] is False
        snap_aggregate = "SELECT COUNT(*), COALESCE(SUM(id), 0) FROM snap_fault"
        assert sql("target", snap_aggregate) == sql("source", snap_aggregate) == "120000\t7200060000"
        assert sql(
            "target",
            "SELECT COUNT(*), MAX(seq) FROM _flowra_sink_batches "
            "WHERE sink_id = CONCAT(DATABASE(), '.snap_fault')",
        ) == "1\t1"

        # 2) Source DDL during incremental sync fails safely before any target
        # write. Adding the compatible target column and calibrating recovers
        # through the normal persisted decision path.
        ddl_call, ddl_read, ddl_wait = make_sync("p06-ddl")
        ddl_settings = dict(job_endpoints)
        ddl_settings["target"] = dict(
            plugin=plugins["sink"],
            config={"profile": "target", "schema_policy": "additive"},
        )
        save_confirmed(ddl_call, ddl_read, ddl_wait, ddl_settings,
                       table="ddl_orders", mode="full_and_incremental", pollIntervalMs=500)
        ddl_call("start")
        ddl_wait(lambda r: r["progress"]["applied"]["seq"] >= 1
                 and r["progress"]["base"]["state"] == "done")
        sql("source", "ALTER TABLE ddl_orders ADD COLUMN extra VARCHAR(20) NULL DEFAULT NULL")
        sql("source", "UPDATE ddl_orders SET extra = 'v' WHERE id = 1")
        deadline = time.time() + 60
        ddl_failed = None
        while time.time() < deadline:
            current = ddl_read()
            if current["status"] == "failed":
                ddl_failed = current
                break
            time.sleep(0.15)
        assert ddl_failed is not None, ddl_read()["diagnostics"]
        assert ddl_failed["progress"]["lastError"]["code"] == "schema_changed", ddl_failed["progress"]["lastError"]
        extra_column = (
            "SELECT COUNT(*) FROM information_schema.columns "
            "WHERE table_schema = DATABASE() AND table_name = 'ddl_orders' "
            "AND column_name = 'extra'"
        )
        assert sql("target", extra_column) == "0"
        original_columns = "SELECT id,label FROM ddl_orders ORDER BY id"
        assert sql("target", original_columns) == sql("source", original_columns)
        sql("target", "ALTER TABLE ddl_orders ADD COLUMN extra VARCHAR(20) NULL DEFAULT NULL")
        preview = cluster.cli(
            config,
            ["invoke", "syncs.calibrate", "--dry-run", "--request-id", "p06-ddl-preview-1"],
            {"syncId": "p06-ddl"},
        )
        assert preview["ok"] is True, preview
        token = preview["result"]["confirmation"]["token"]
        assert token
        confirmed = cluster.cli(
            config,
            ["invoke", "syncs.calibrate", "--confirm", token, "--request-id", "p06-ddl-calibrate-1"],
            {"syncId": "p06-ddl"},
        )
        assert confirmed["ok"] is True, confirmed
        ddl_calibrated = ddl_wait(
            lambda r: r["progress"]["generation"] >= 2
            and r["progress"]["applied"]["seq"] >= 2
            and r["progress"]["base"]["state"] == "done",
            timeout=120,
        )
        ddl_call("pause")
        ddl_paused = ddl_wait(lambda r: r["status"] == "paused")
        assert ddl_paused["progress"]["checkpoint"]["pendingOutput"] is False
        extended_rows = "SELECT id,label,IFNULL(extra,'<null>') FROM ddl_orders ORDER BY id"
        assert sql("target", extended_rows) == sql("source", extended_rows) == (
            "1\tone\tv\n2\ttwo\t<null>\n3\tthree\t<null>")
        assert ddl_calibrated["progress"]["generation"] == ddl_paused["progress"]["generation"]

        # 3) User-approved 10-minute sustained sync + live faults. The 72-hour
        # gate is deferred to F24 and is not represented as completed here.
        # Default to the fast functional matrix; the accepted 10-minute gate
        # is an explicit local/release-gate run (FLOWRA_P06_SOAK_SECONDS=600).
        soak_seconds = max(0, int(os.environ.get("FLOWRA_P06_SOAK_SECONDS", "0")))
        soak_summary = {"enabled": soak_seconds > 0, "seconds": soak_seconds}
        if soak_seconds > 0:
            soak_call, soak_read, soak_wait = make_sync("p06-soak")
            soak_settings = dict(job_endpoints)
            soak_settings["target"] = dict(
                plugin=plugins["sink"],
                config={
                    "profile": "target",
                    "schema_policy": "block",
                    "ledger_retention_batches": 32,
                },
            )
            save_confirmed(soak_call, soak_read, soak_wait, soak_settings,
                           table="soak_orders", mode="full_and_incremental", pollIntervalMs=1000)
            soak_call("start")
            soak_wait(lambda r: r["progress"]["applied"]["seq"] >= 1, timeout=60)
            stop_writing = threading.Event()
            writer_state = {"iterations": 0, "errors": []}

            def writer():
                n = 0
                while not stop_writing.is_set():
                    try:
                        n += 1
                        key = 1000 + n
                        statement = (
                            "START TRANSACTION; "
                            f"INSERT INTO soak_orders VALUES({key}, 'v{n}'); "
                            f"UPDATE soak_orders SET label = 'u{n}' WHERE id = {1 + (n % 5)}; "
                            f"UPDATE soak_orders SET label = 'f{n}' WHERE id = 50; "
                        )
                        if n > 80:
                            statement += f"DELETE FROM soak_orders WHERE id = {key - 80}; "
                        statement += "COMMIT"
                        sql("source", statement)
                        writer_state["iterations"] = n
                    except Exception as error:  # surfaced after the loop
                        writer_state["errors"].append(str(error)[:200])
                        time.sleep(0.1)
                    time.sleep(0.25)

            writer_thread = threading.Thread(target=writer, daemon=True)
            writer_thread.start()
            soak_started = time.monotonic()
            kill_times = [max(5, soak_seconds // 6), max(10, (3 * soak_seconds) // 4)]
            fault_time = max(10, soak_seconds // 2)
            fault_done = False
            fault_events = {"coordinatorKills": 0, "targetFaults": 0}
            worker_peak_rss_kib = 0
            while time.monotonic() - soak_started < soak_seconds:
                elapsed = time.monotonic() - soak_started
                try:
                    status = Path(f"/proc/{worker.pid}/status").read_text()
                    rss = int(next(line.split()[1] for line in status.splitlines()
                                   if line.startswith("VmRSS:")))
                    worker_peak_rss_kib = max(worker_peak_rss_kib, rss)
                except (OSError, StopIteration, ValueError):
                    pass
                if kill_times and elapsed >= kill_times[0]:
                    kill_times.pop(0)
                    coordinator.kill()
                    coordinator.wait(timeout=10)
                    coordinator = start("coordinator")
                    fault_events["coordinatorKills"] += 1
                if not fault_done and elapsed >= fault_time:
                    sql("target", "CREATE TRIGGER fail_soak BEFORE UPDATE ON soak_orders "
                                  "FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='soak fixture'")
                    deadline = time.time() + 60
                    soak_failed = None
                    while time.time() < deadline:
                        current = soak_read()
                        if current["status"] == "failed" \
                                and current["progress"]["checkpoint"]["pendingOutput"]:
                            soak_failed = current
                            break
                        time.sleep(0.1)
                    assert soak_failed is not None, soak_read()["diagnostics"]
                    sql("target", "DROP TRIGGER fail_soak")
                    soak_call("resume")
                    fault_events["targetFaults"] += 1
                    fault_done = True
                time.sleep(0.5)
            stop_writing.set()
            writer_thread.join(timeout=30)
            assert not writer_state["errors"], writer_state["errors"][:3]
            iterations = writer_state["iterations"]
            assert iterations >= max(10, soak_seconds // 2), iterations
            expected_changes = 3 * min(iterations, 80) + 4 * max(iterations - 80, 0)
            deadline = time.time() + 180
            caught = None
            while time.time() < deadline:
                current = soak_read()
                if current["progress"]["incremental"]["changes"] >= expected_changes:
                    caught = current
                    break
                if current["status"] == "failed":
                    raise AssertionError(current["progress"]["lastError"])
                time.sleep(0.25)
            assert caught is not None, (expected_changes, soak_read()["progress"])
            soak_call("pause")
            soak_paused = soak_wait(lambda r: r["status"] == "paused", timeout=60)
            soak_rows = "SELECT id,label FROM soak_orders ORDER BY id"
            assert sql("target", soak_rows) == sql("source", soak_rows)
            ledger_batches, ledger_max = map(int, sql(
                "target",
                "SELECT COUNT(*), COALESCE(MAX(seq), 0) FROM _flowra_sink_batches "
                "WHERE sink_id = CONCAT(DATABASE(), '.soak_orders')",
            ).split("\t"))
            applied_seq = soak_paused["progress"]["applied"]["seq"]
            assert ledger_max == applied_seq and applied_seq > 30, (ledger_max, applied_seq)
            assert ledger_batches <= 32, ledger_batches
            assert worker_peak_rss_kib < 768 * 1024, worker_peak_rss_kib
            soak_summary = {
                "enabled": True,
                "seconds": soak_seconds,
                "iterations": iterations,
                "expectedChanges": expected_changes,
                "appliedChanges": caught["progress"]["incremental"]["changes"],
                "coordinatorKills": fault_events["coordinatorKills"],
                "targetFaults": fault_events["targetFaults"],
                "ledgerBatches": ledger_batches,
                "ledgerMaxSeq": ledger_max,
                "appliedSeq": applied_seq,
                "workerPeakRssKiB": worker_peak_rss_kib,
            }

        # P08 R09: keep the management API saturated (incomplete slow sockets
        # plus concurrent valid calls) while the real single-table sync moves
        # rows, then kill and restart the Coordinator under that load. Compare
        # the loaded end-to-end commit latency against the idle baseline.
        p08_enabled = os.environ.get("FLOWRA_P08_CONTROL") == "yes"
        p08_summary = {"enabled": p08_enabled}
        if p08_enabled:
            for side in ("source", "target"):
                sql(side, "CREATE TABLE p08_orders(id BIGINT PRIMARY KEY, label VARCHAR(100) NOT NULL) ENGINE=InnoDB")
            sql("source", "INSERT INTO p08_orders VALUES(1,'seed-a'),(2,'seed-b')")
            sql("target", "CREATE TRIGGER p08_ts BEFORE INSERT ON p08_orders FOR EACH ROW "
                          "SET NEW.label = CONCAT(NEW.label, '|', DATE_FORMAT(NOW(6), '%Y-%m-%d %H:%i:%s.%f'))")
            p08_call, p08_read, p08_wait = make_sync("p08-orders")
            save_confirmed(p08_call, p08_read, p08_wait, job_endpoints,
                           table="p08_orders", mode="full_and_incremental", pollIntervalMs=100)
            p08_call("start")
            p08_wait(lambda r: r["progress"]["applied"]["seq"] >= 1
                     and r["progress"]["base"]["state"] == "done", timeout=90)

            def insert_and_wait(key, prefix):
                sql("source", f"INSERT INTO p08_orders VALUES({key}, CONCAT('{prefix}', "
                              "DATE_FORMAT(NOW(6), '%Y-%m-%d %H:%i:%s.%f')))")
                deadline = time.monotonic() + 30
                while time.monotonic() < deadline:
                    observed = sql("target", f"SELECT label FROM p08_orders WHERE id = {key}")
                    if observed:
                        source_label, target_label = observed.split("|", 1)
                        source_time = datetime.strptime(source_label[1:], "%Y-%m-%d %H:%M:%S.%f")
                        target_time = datetime.strptime(target_label, "%Y-%m-%d %H:%M:%S.%f")
                        return max(0.0, (target_time - source_time).total_seconds())
                    time.sleep(0.01)
                raise AssertionError(f"p08 row {key} did not commit")

            discovery = json.loads((root / "coordinator.management.json").read_text())
            management_host, management_port = discovery["address"].rsplit(":", 1)
            management_port = int(management_port)
            admin_token = (root / "admin.token").read_text().strip()

            def raw_management(request_id, *, timeout=3.0):
                with cluster.socket.create_connection(
                        (management_host, management_port), timeout=timeout) as connection:
                    connection.settimeout(timeout)
                    connection.sendall((json.dumps({
                        "apiVersion": "v1", "requestId": request_id,
                        "token": admin_token, "kind": "capabilities", "params": {},
                    }) + "\n").encode())
                    data = b""
                    while not data.endswith(b"\n"):
                        chunk = connection.recv(65536)
                        if not chunk:
                            break
                        data += chunk
                    return json.loads(data) if data else None

            # Occupy three of four API workers with incomplete requests; the
            # remaining worker must still answer a valid request promptly.
            slow_sockets = []
            for _ in range(3):
                slow = cluster.socket.create_connection((management_host, management_port), timeout=3)
                slow.sendall(b'{"apiVersion":"v1","requestId":"slow-partial"')
                slow_sockets.append(slow)
            time.sleep(0.15)
            prompt_started = time.monotonic()
            prompt = raw_management("p08-prompt")
            assert prompt and prompt.get("ok") is True, prompt
            assert time.monotonic() - prompt_started < 0.8, "slow socket blocked another request"

            for slow in slow_sockets:
                slow.close()

            # Freeze both workloads before the first run: three pairs, one
            # warm-up then 15 measured writes on each side of every pair.
            def percentiles(samples):
                ascending = sorted(samples)
                return {f"p{q}Ms": round(1000 * ascending[(q * len(ascending) - 1) // 100], 2)
                        for q in (50, 95, 99)}

            def resources():
                proc = Path("/proc") / str(coordinator.pid)
                times = (proc / "stat").read_text().split()
                hwm = next(row for row in (proc / "status").read_text().splitlines()
                           if row.startswith("VmHWM:"))
                return (time.monotonic(), int(times[13]) + int(times[14]), int(hwm.split()[1]))

            def sample_window(first_key, prefix):
                insert_and_wait(first_key, "W")
                before, start_ticks, _ = resources()
                samples = [insert_and_wait(first_key + n, prefix) for n in range(1, 16)]
                after, end_ticks, peak = resources()
                wall = after - before
                return samples, {
                    **percentiles(samples),
                    "rowsPerSecond": round(len(samples) / wall, 3),
                    "coordinatorCpuPctOfCore": round(
                        100 * (end_ticks - start_ticks) / os.sysconf("SC_CLK_TCK") / wall, 2),
                    "coordinatorPeakRssKiB": peak,
                }

            idle_latencies, loaded_latencies, rounds = [], [], []
            for run_id in range(3):
                draft_id = f"p08-draft-{run_id}"
                saved = cluster.ok_invoke(config, "syncs.save", {"syncId": draft_id})
                assert saved["revision"] == 1
                baseline, idle_stats = sample_window(10 + run_id * 16, "B")
                # A separate process prevents generator threads from competing
                # with the measurement loop for the Python interpreter lock.
                load_process = subprocess.Popen(
                    [shutil.which("python3") or "python3", "-B", ROOT / "scripts/p08_management_load.py",
                     management_host, str(management_port), root / "admin.token", str(run_id)],
                    stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                try:
                    time.sleep(0.3)
                    samples, active_stats = sample_window(100 + run_id * 16, "L")
                finally:
                    try:
                        load_output, load_errors = load_process.communicate("stop\n", timeout=15)
                    except subprocess.TimeoutExpired:
                        load_process.kill()
                        load_process.wait(timeout=5)
                        raise
                assert load_process.returncode == 0, load_errors[:300]
                load_stats = json.loads(load_output)
                assert not load_stats["errors"], load_stats["errors"][:3]
                assert load_stats["writes"] > 0 and load_stats["reads"] > 0, load_stats
                assert load_stats["busy"] > 0 and load_stats["timeout"] == 0, load_stats
                assert load_stats["maxResponseBytes"] <= 512 * 1024
                assert read("sync", draft_id)["revision"] == load_stats["writes"] + 1
                api = raw_management(f"p08-metrics-{run_id}")["result"]["server"]["api"]
                assert api["workers"] == 4 and api["queueCapacity"] == 2
                assert api["maxObservedInFlight"] <= 4 and api["rejectedBusy"] > 0, api
                assert api["controller"]["ticks"] > prompt["result"]["server"]["api"]["controller"]["ticks"]
                assert api["controller"]["errors"] == 0, api
                idle_latencies.extend(baseline)
                loaded_latencies.extend(samples)
                rounds.append({"idle": idle_stats, "loaded": active_stats, "traffic": load_stats, "api": api})
                print(json.dumps({"p08Round": run_id + 1, **rounds[-1]}), flush=True)
            load_stats = {key: sum(r["traffic"][key] for r in rounds)
                          for key in ("ok", "busy", "timeout", "reads", "writes")}
            idle_mean = sum(idle_latencies) / len(idle_latencies)
            loaded_mean = sum(loaded_latencies) / len(loaded_latencies)
            idle_median = sorted(idle_latencies)[len(idle_latencies) // 2]
            loaded_median = sorted(loaded_latencies)[len(loaded_latencies) // 2]
            assert loaded_median <= idle_median * 1.10, (
                idle_latencies, loaded_latencies, idle_median, loaded_median)

            # Kill and restart the Coordinator while the sync is still
            # streaming, then prove the next key commits exactly once and the
            # checkpoint ledger agrees with the applied sequence.
            coordinator.kill()
            coordinator.wait(timeout=10)
            coordinator = start("coordinator")
            restart_latency = insert_and_wait(200, "R")
            expected_changes = 3 * 2 * (1 + 15) + 1
            p08_paused = p08_wait(lambda r: r["progress"]["incremental"]["changes"] >= expected_changes, timeout=60)
            p08_call("pause")
            p08_paused = p08_wait(lambda r: r["status"] == "paused", timeout=60)
            source_rows = dict(line.split("\t", 1)
                               for line in sql("source", "SELECT id,label FROM p08_orders").splitlines())
            target_rows = dict(line.split("\t", 1)
                               for line in sql("target", "SELECT id,label FROM p08_orders").splitlines())
            assert source_rows.keys() == target_rows.keys(), (source_rows, target_rows)
            for key, label in source_rows.items():
                assert target_rows[key].split("|", 1)[0] == label, (key, label, target_rows[key])
            expected_rows = 2 + expected_changes
            assert len(source_rows) == expected_rows, source_rows
            applied_seq = p08_paused["progress"]["applied"]["seq"]
            ledger = sql(
                "target",
                "SELECT COUNT(*), COALESCE(MAX(seq), 0) FROM _flowra_sink_state "
                "WHERE sink_id = CONCAT(DATABASE(), '.p08_orders')",
            )
            state_count, state_seq = map(int, ledger.split("\t"))
            assert state_count == 1 and state_seq == applied_seq, (ledger, applied_seq)
            assert p08_paused["progress"]["checkpoint"]["pendingOutput"] is False
            p08_summary = {
                "enabled": True,
                "rounds": rounds,
                "idle": percentiles(idle_latencies),
                "loaded": percentiles(loaded_latencies),
                "medianChangePct": round((loaded_median / idle_median - 1) * 100, 3),
                "apiReads": load_stats["reads"],
                "apiWrites": load_stats["writes"],
                "idleLatencyMs": [round(value * 1000, 1) for value in idle_latencies],
                "loadedLatencyMs": [round(value * 1000, 1) for value in loaded_latencies],
                "idleMeanMs": round(idle_mean * 1000, 1),
                "loadedMeanMs": round(loaded_mean * 1000, 1),
                "idleMedianMs": round(idle_median * 1000, 1),
                "loadedMedianMs": round(loaded_median * 1000, 1),
                "restartLatencyMs": round(restart_latency * 1000, 1),
                "apiOk": load_stats["ok"],
                "apiBusy": load_stats["busy"],
                "apiTimeouts": load_stats["timeout"],
                "rows": expected_rows,
                "appliedSeq": applied_seq,
                "restartRecovered": True,
            }

        # P07: multi-table units dynamically placed across two Workers, a
        # hard placement constraint, and a Worker kill during an incremental
        # target transaction with reassignment to the surviving Worker.
        p07_summary = {"enabled": p07_enabled}
        if p07_enabled:
            def save_group(sync_id, tables, scheduling, mode="full_and_incremental"):
                saved = cluster.ok_invoke(config, "syncs.save", {
                    "syncId": sync_id, "name": sync_id, "tables": tables, "mode": mode,
                    "pollIntervalMs": 150,
                    "source": dict(plugin=plugins["source"], config={"profile": "source"}),
                    "target": dict(plugin=plugins["sink"], config={"profile": "target"}),
                    "scheduling": scheduling,
                    "mapping": {"confirmed": False},
                })
                assert saved["group"]["total"] == len(tables), saved
                cluster.ok_invoke(config, "syncs.test", {"syncId": sync_id})
                members = [member["id"] for member in saved["members"]]
                deadline = time.time() + 60
                while True:
                    checked = [read("sync", member) for member in members]
                    states = [
                        (record["checks"]["source"], record["checks"]["target"])
                        for record in checked
                    ]
                    if all(source and target and source["state"] != "pending"
                           and target["state"] != "pending" for source, target in states):
                        errors = [(member, side) for member, record in zip(members, checked)
                                  for side in ("source", "target")
                                  if record["checks"][side]["state"] != "ok"]
                        assert not errors, errors
                        break
                    assert time.time() < deadline, [record["checks"] for record in checked]
                    time.sleep(0.1)
                current = read("sync", sync_id)
                cluster.ok_invoke(config, "syncs.save", {
                    "syncId": sync_id, "expectedRevision": current["revision"],
                    "tables": tables, "mapping": {"confirmed": True},
                })
                started = cluster.ok_invoke(config, "syncs.start", {"syncId": sync_id})
                assert started["status"] == "running", started["status"]
                return members

            def wait_group(sync_id, predicate, timeout=120):
                deadline = time.time() + timeout
                while True:
                    current = read("sync", sync_id)
                    if predicate(current):
                        return current
                    assert current["status"] != "failed", current["diagnostics"]
                    assert time.time() < deadline, current["diagnostics"]
                    time.sleep(0.15)

            def member_job_workers(members):
                observed = {}
                for member in members:
                    record = read("sync", member)
                    for entry in record["history"]:
                        job_id = entry.get("jobId")
                        if not job_id or job_id in observed:
                            continue
                        job = cluster.ok_call(config, ["resources", "get", "job", job_id])
                        job = job.get("resource", job)
                        assignments = job.get("assignments") or []
                        if assignments:
                            observed[job_id] = assignments[0]["worker"]
                return observed

            spread_scheduling = {
                "pool": "default", "algorithm": {"id": "spread", "version": "1"},
                "priority": "normal",
                "placement": {"mode": "preferred", "workerIds": ["worker-a", "worker-b"]},
            }
            main_members = save_group("p07-group", ["p07_orders", "p07_invoices"], spread_scheduling)
            for member in main_members:
                deadline = time.time() + 120
                while True:
                    record = read("sync", member)
                    if record["progress"]["base"]["state"] == "done" \
                            and record["progress"]["applied"]["seq"] >= 1:
                        break
                    assert record["status"] != "failed", record["progress"].get("lastError")
                    assert time.time() < deadline, record["progress"]
                    time.sleep(0.1)
            base_jobs = {job: worker for job, worker in member_job_workers(main_members).items()
                         if job.endswith("-srcbase") or job.endswith("-sinkbase")}
            spread_workers = sorted(set(base_jobs.values()))
            assert spread_workers == ["worker-a", "worker-b"], base_jobs

            constrained_members = save_group("p07-constrained", ["p07_constrained"], {
                "pool": "default", "placement": {"mode": "required", "workerIds": ["worker-b"]},
            }, mode="snapshot_only")
            wait_group("p07-constrained", lambda r: r["status"] == "completed", timeout=90)
            constrained_jobs = {
                job: worker for job, worker in member_job_workers(constrained_members).items()
                if job.endswith("-srcbase") or job.endswith("-sinkbase")
            }
            constrained_workers = sorted(set(constrained_jobs.values()))
            assert constrained_workers == ["worker-b"], constrained_jobs
            assert sql("target", "SELECT COUNT(*) FROM p07_constrained") == "20"
            assert sql("target", "SELECT id,label FROM p07_constrained ORDER BY id") == \
                sql("source", "SELECT id,label FROM p07_constrained ORDER BY id")

            sql("target", "CREATE TRIGGER p07_hold BEFORE UPDATE ON p07_orders "
                          "FOR EACH ROW SET @p07_sleep = SLEEP(3)")
            for table in ("p07_orders", "p07_invoices"):
                sql("source",
                    f"START TRANSACTION; INSERT INTO {table} VALUES(1000, 'inc'); "
                    f"UPDATE {table} SET label='changed' WHERE id=1; "
                    f"DELETE FROM {table} WHERE id=2; COMMIT")
            held_id = None
            deadline = time.time() + 40
            while time.time() < deadline:
                order = read("sync", main_members[0])
                if order["progress"].get("activeStep") == "sink_incremental" \
                        and sql("target", "SELECT COUNT(*) FROM information_schema.processlist "
                                          "WHERE STATE='User sleep'") != "0":
                    held_id = order["progress"]["activeJobId"]
                    break
                time.sleep(0.05)
            assert held_id, read("sync", main_members[0])["progress"]
            held_job = cluster.ok_call(config, ["resources", "get", "job", held_id])
            held_job = held_job.get("resource", held_job)
            killed_worker = held_job["assignments"][0]["worker"]
            victim = worker if killed_worker == "worker-a" else worker_b
            victim.kill()
            victim.wait(timeout=10)
            deadline = time.time() + 60
            while True:
                if sql("target", "SELECT COUNT(*) FROM p07_orders WHERE id=1000") == "1":
                    break
                assert time.time() < deadline, read("sync", main_members[0])["progress"]
                time.sleep(0.15)
            sql("target", "DROP TRIGGER p07_hold")
            for member in main_members:
                deadline = time.time() + 60
                while True:
                    record = read("sync", member)
                    if record["progress"]["incremental"]["changes"] >= 3:
                        break
                    assert record["status"] != "failed", record["progress"].get("lastError")
                    assert time.time() < deadline, record["progress"]
                    time.sleep(0.15)
            cluster.ok_invoke(config, "syncs.pause", {"syncId": "p07-group"})
            paused_group = wait_group("p07-group", lambda r: r["status"] == "paused", timeout=60)
            for member in main_members:
                record = read("sync", member)
                table = record["table"]
                assert sql("target", f"SELECT id,label FROM {table} ORDER BY id") == \
                    sql("source", f"SELECT id,label FROM {table} ORDER BY id")
                ledger_seq = sql(
                    "target",
                    f"SELECT seq FROM _flowra_sink_state WHERE sink_id = CONCAT(DATABASE(), '.{table}')",
                )
                assert int(ledger_seq) == record["progress"]["applied"]["seq"], (table, ledger_seq)
                assert record["progress"]["checkpoint"]["pendingOutput"] is False
            p07_summary = {
                "enabled": True,
                "baseWorkers": spread_workers,
                "baseJobs": len(base_jobs),
                "constrainedWorkers": constrained_workers,
                "killedWorker": killed_worker,
                "failoverRecovered": True,
                "rowsByTable": {
                    table: len(sql("target", f"SELECT id FROM {table}").splitlines())
                    for table in ("p07_orders", "p07_invoices", "p07_constrained")
                },
                "groupStatus": paused_group["status"],
            }

        browser = os.environ.get("FLOWRA_P06_BROWSER") == "yes"
        if browser:
            if p07_enabled:
                # Rejoin only after proving takeover and checking the target.
                # The existing single-table browser scenario pins worker-a.
                start(killed_worker)
                cluster.wait_for(lambda: len(cluster.ok_call(config, ["resources", "list", "node"])["items"]) == 2,
                                 20, "Worker re-registration after P07 failover")
            port = start_studio()
            base_url = f"http://127.0.0.1:{port}"
            command, node_env = browser_command()
            subprocess.run([*command, base_url, "create"], cwd=root, env=node_env, check=True, timeout=240)
            records = cluster.ok_call(config, ["resources", "list", "sync"])["items"]
            created = [item for item in records if item.get("table") == "ui_orders"]
            assert len(created) == 1, created
            ui_id = created[0]["id"]
            assert created[0].get("pendingOutput") is False, created[0]
            ui = {"syncId": ui_id}

            def ui_read():
                return read("sync", ui_id)

            def ui_wait(predicate):
                for _ in range(160):
                    record = ui_read()
                    if predicate(record):
                        return record
                    time.sleep(.25)
                raise AssertionError(record["diagnostics"])

            paused_ui = ui_wait(lambda r: r["status"] == "paused" and r["progress"]["applied"]["seq"] >= 1
                                and r["progress"]["checkpoint"]["checkpointId"] == r["progress"]["applied"]["seq"])
            assert paused_ui["progress"]["checkpoint"]["pendingOutput"] is False
            assert sql("target", "SELECT id,label FROM ui_orders ORDER BY id") == "1\tone\n2\ttwo"
            for table in ("ui_group_a", "ui_group_b"):
                rows = f"SELECT id,label FROM {table} ORDER BY id"
                assert sql("source", rows) == sql("target", rows)
            # Reject an incremental write, then drop the trigger once the
            # persisted pending decision is visible. The page reopens the
            # failed task, observes the pending checkpoint without calibration,
            # and retries the original decision until the target confirms it.
            sql("target", "DELIMITER //\n"
                          "CREATE TRIGGER fail_ui BEFORE INSERT ON ui_orders FOR EACH ROW\n"
                          "BEGIN\n"
                          "  IF NEW.id = 777 THEN\n"
                          "    SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'pending fixture';\n"
                          "  END IF;\n"
                          "END//\n"
                          "DELIMITER ;\n")
            sql("source", "INSERT INTO ui_orders VALUES(777,'retry')")
            dropped = threading.Event()

            def drop_trigger():
                deadline = time.time() + 90
                while time.time() < deadline:
                    try:
                        current = ui_read()
                    except Exception:
                        time.sleep(.25)
                        continue
                    if (current.get("status") == "failed"
                            and current["progress"]["checkpoint"]["pendingOutput"]):
                        sql("target", "DROP TRIGGER fail_ui")
                        dropped.set()
                        return
                    time.sleep(.2)

            thread = threading.Thread(target=drop_trigger, daemon=True)
            thread.start()
            subprocess.run([*command, base_url, "pending", ui_id], cwd=root, env=node_env, check=True, timeout=240)
            thread.join(timeout=5)
            assert dropped.is_set(), "pending browser phase did not observe a failed pending output"
            final_ui = ui_wait(lambda r: r["status"] == "paused" and r["progress"]["applied"]["seq"] >= 2)
            checkpoint = final_ui["progress"]["checkpoint"]
            assert checkpoint["pendingOutput"] is False and checkpoint["checkpointId"] >= 2
            ui_rows = "SELECT id,label FROM ui_orders ORDER BY id"
            assert sql("target", ui_rows) == sql("source", ui_rows) == "1\tone\n2\ttwo\n777\tretry"
            # The shared ledger holds batches of every sync task in this
            # database; inspect the most recently written sink (this task).
            ledger = sql("target",
                         "SELECT s.seq, COUNT(b.seq), COUNT(DISTINCT b.handle), COALESCE(MAX(b.seq), 0) "
                         "FROM _flowra_sink_state s LEFT JOIN _flowra_sink_batches b "
                         "ON b.sink_id = s.sink_id GROUP BY s.sink_id, s.seq "
                         "ORDER BY s.updated_at DESC LIMIT 1")
            assert ledger == "\t".join([str(checkpoint["checkpointId"])] * 4), ledger

        summary = {
            "recovered": True, "retried": True, "checkpoints": head["checkpointId"], "rows": 3,
            "changes": paused["progress"]["incremental"]["changes"],
            "timeoutMs": 1500, "timeoutCode": "sink_timeout",
            "timeoutCheckpointId": blocked_timeout["checkpointId"], "timeoutRetried": True,
            "staleAssignmentRejected": True, "leaseRecovered": True,
            "targetFenceRejected": True, "fenceGenerationAdvanced": True,
            "snapshotKillRecovered": True, "ddlRecovered": True,
            "soak": soak_summary, "p08": p08_summary, "p07": p07_summary,
            "browser": browser,
        }
        summary_path = os.environ.get("FLOWRA_FIXTURE_SUMMARY")
        if summary_path:
            Path(summary_path).write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n")
        print(json.dumps(summary), flush=True)
    finally:
        for process in reversed(processes):
            if process.poll() is None:
                process.kill()
            process.wait(timeout=10)


if __name__ == "__main__":
    if not os.environ.get("FLOWRA_CGROUP_ROOT"):
        raise SystemExit("requires an isolated delegated cgroup v2 subtree")
    with_services(exercise, expose_test_sql=True)
