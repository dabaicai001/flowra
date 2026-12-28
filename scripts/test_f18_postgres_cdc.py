#!/usr/bin/env python3
"""F18 real PostgreSQL CDC verification for the Rust PostgreSQL source adapter.

Runs on Linux/WSL2 with Docker and the release binaries. It provisions a
disposable TLS PostgreSQL 16 instance, applies the trigger-based CDC SQL in
ops/postgres-cdc.sql, drives the native plugin over native-v1 frames and
reproduces: initial snapshot, incremental changes, replay, a database outage
and reconnect, blocked TRUNCATE, an incompatible schema change, the explicit
rebase repair, and resuming from the repaired snapshot without a gap.

Usage:
    cargo build --release --locked -p flowra -p flowra-stream-io --bins
    FLOWRA_F16_BIN_DIR=$PWD/target/release python3 scripts/test_f18_postgres_cdc.py
Environment:
    FLOWRA_F18_SUMMARY   optional JSON summary path
    FLOWRA_F16_KEEP=1    keep containers/network/certificates for inspection
"""
import json
import os
import secrets
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_f16_stream_io import (  # noqa: E402
    BIN,
    ROOT,
    Checks,
    Native,
    Services,
    log,
    run,
)


def psql_raw(pg, sql):
    """Run SQL and return (returncode, stdout+stderr)."""
    result = run(
        ["docker", "exec", "-i", pg, "psql", "-X", "-q", "-U", "flowra", "-d", "flowra",
         "-v", "ON_ERROR_STOP=1", "-Atc", sql],
        check=False, timeout=120)
    return result.returncode, (result.stdout + result.stderr).decode()


def pg_ready(pg):
    return run(["docker", "exec", pg, "pg_isready", "-U", "flowra", "-d", "flowra"],
               check=False).returncode == 0


def main():
    for needed in ["flowra", "flowra-postgres-source"]:
        if not (BIN / needed).is_file():
            raise SystemExit(f"missing Linux binary {BIN / needed}; build the release bins first")
    if os.name == "nt":
        raise SystemExit("run this script inside WSL/Linux where Docker is available")

    work = Path(tempfile.mkdtemp(prefix="flowra-f18-"))
    services = Services(work)
    checks = Checks()
    started = time.monotonic()
    native = []
    summary = {"ok": False, "checks": []}
    try:
        log(f"work dir {work}")
        services.make_ca()
        ips = services.create_network()
        admin_password = "f18-" + secrets.token_hex(10)
        plugin_password = "f18-" + secrets.token_hex(10)
        services.leaf("pg", ip=ips["pg"], dns="pg.internal")

        pg = services.start_postgres(ips["pg"], admin_password)
        log("PostgreSQL ready")
        services.psql(pg, file=ROOT / "ops/stream-batches.sql")
        services.psql(pg, sql="CREATE TABLE public.orders(id bigint primary key, "
                              "region text, amount int)")
        services.psql(pg, sql="INSERT INTO public.orders VALUES "
                              "(1,'east',100),(2,'west',250),(3,'north',75)")
        services.psql(pg, file=ROOT / "ops/postgres-cdc.sql",
                      extra=("--set", "source=public.orders"))
        services.psql(pg, sql=f"""
            CREATE ROLE flowra_plugin LOGIN PASSWORD '{plugin_password}';
            GRANT CONNECT ON DATABASE flowra TO flowra_plugin;
            GRANT USAGE ON SCHEMA flowra_cdc, flowra_io TO flowra_plugin;
            GRANT SELECT ON flowra_cdc.status, flowra_cdc.changes TO flowra_plugin;
            GRANT SELECT, INSERT ON flowra_io.batches TO flowra_plugin;
            GRANT EXECUTE ON FUNCTION flowra_io.limit_batches() TO flowra_plugin;
        """)
        status = services.psql(pg, sql="SELECT valid, floor_seq, next_seq FROM flowra_cdc.status").strip()
        checks.ok("snapshot boundary: valid feed with three SNAPSHOT rows", status == "t|0|3", status)

        flowra = str(BIN / "flowra")
        vault_key = work / "vault.key"
        vault = work / "vault.json"
        run([flowra, "security", "vault-keygen", vault_key])
        run([flowra, "security", "vault-init", vault, "--key-file", vault_key])
        for name, value in {"pg_user": "flowra_plugin", "pg_password": plugin_password}.items():
            run([flowra, "security", "vault-set", vault, "--key-file", vault_key,
                 "--name", name], input=(value + "\n").encode())
        ca = str(services.certs / "ca.crt")
        batches = {"host": ips["pg"], "port": 5432, "database": "flowra", "ca": ca,
                   "user_secret": "pg_user", "password_secret": "pg_password"}
        profiles = work / "profiles.json"
        profiles.write_text(json.dumps({"streams": {
            "pg_src": {"stream": "orders_cdc", "batches": batches,
                       "endpoint": {"kind": "postgres", "source": dict(batches)}},
            "pg_wrong_ca": {"stream": "orders_cdc", "batches": batches,
                            "endpoint": {"kind": "postgres",
                                         "source": dict(batches, ca=str(services.certs / "rogue.crt"))}},
            "pg_loopback": {"stream": "orders_cdc", "batches": batches,
                            "endpoint": {"kind": "postgres",
                                         "source": dict(batches, host="127.0.0.1")}},
        }}))
        env = dict(os.environ, FLOWRA_NATIVE_PROFILES=str(profiles), FLOWRA_VAULT=str(vault),
                   FLOWRA_VAULT_KEY_FILE=str(vault_key))
        p = Native(BIN / "flowra-postgres-source", env)
        native.append(p)

        r = p.call("discover", {"profile": "pg_src"})
        checks.ok("discover", r.get("ok") and [f["name"] for f in r["result"]["schema"]] ==
                  ["seq", "event"], r)

        # 1. Initial snapshot rows (seq 0..2) are read from the same ordered feed as changes.
        r = p.call("read", {"profile": "pg_src"}, {"offset": 0, "limit": 10})
        checks.ok("initial snapshot is read in sequence", r.get("ok"), r)
        recs = r["result"]["records"]
        checks.ok("snapshot rows carry op/before/after",
                  [x["seq"] for x in recs] == [0, 1, 2] and
                  [x["event"]["op"] for x in recs] == ["SNAPSHOT"] * 3 and
                  [x["event"]["after"]["id"] for x in recs] == [1, 2, 3] and
                  all(x["event"]["before"] is None for x in recs), recs)
        checks.ok("snapshot next offset", r["result"]["next"] == 3 and r["result"]["done"] is False, r)

        # 2. Full snapshot to incremental switch: insert/update/delete become seq 3..5.
        services.psql(pg, sql="INSERT INTO public.orders VALUES (4,'south',400); "
                              "UPDATE public.orders SET amount = amount + 5 WHERE id = 2; "
                              "DELETE FROM public.orders WHERE id = 3;")
        r = p.call("read", {"profile": "pg_src"}, {"offset": 3, "limit": 10})
        checks.ok("incremental changes continue after snapshot", r.get("ok"), r)
        recs = r["result"]["records"]
        checks.ok("insert/update/delete images are ordered and complete",
                  [x["seq"] for x in recs] == [3, 4, 5] and
                  [x["event"]["op"] for x in recs] == ["INSERT", "UPDATE", "DELETE"] and
                  recs[0]["event"]["after"]["id"] == 4 and
                  recs[1]["event"]["before"]["amount"] == 250 and
                  recs[1]["event"]["after"]["amount"] == 255 and
                  recs[2]["event"]["before"]["id"] == 3 and recs[2]["event"]["after"] is None, recs)
        checks.ok("incremental next offset", r["result"]["next"] == 6, r)
        replay = p.call("read", {"profile": "pg_src"}, {"offset": 3, "limit": 10})
        checks.ok("at-least-once replay is deterministic at the same offset",
                  replay.get("ok") and replay["result"]["records"] == recs, replay)

        # 3. Snapshot staging through the bounded shared batch table.
        r = p.call("snapshot", {"profile": "pg_src"}, {"offset": 2, "limit": 3})
        checks.ok("snapshot stages one bounded batch", r.get("ok") and
                  r["result"]["snapshot"]["rows"] == 3 and r["result"]["snapshot"]["next"] == 5, r)
        handle, digest = r["result"]["snapshot"]["handle"], r["result"]["snapshot"]["digest"]
        row = services.psql(
            pg, sql=f"SELECT digest || '|' || body FROM flowra_io.batches "
                    f"WHERE stream='orders_cdc' AND handle='{handle}'").strip()
        stored_digest, _, stored_body = row.partition("|")
        checks.ok("staged batch binds digest to body", stored_digest == digest and
                  json.loads(stored_body)[0]["seq"] == 2 and len(json.loads(stored_body)) == 3,
                  row[:300])
        again = p.call("snapshot", {"profile": "pg_src"}, {"offset": 2, "limit": 3})
        checks.ok("snapshot replay is idempotent", again.get("ok") and
                  again["result"]["snapshot"]["handle"] == handle, again)
        r = p.call("snapshot", {"profile": "pg_src"}, {"offset": 6})
        checks.ok("snapshot at head is idle", r.get("ok") and
                  r["result"]["snapshot"].get("idle") is True and r["result"]["snapshot"]["next"] == 6, r)

        # 4. Database outage: the call fails closed, then a fresh connection resumes at the offset.
        run(["docker", "stop", pg])
        r = p.call("read", {"profile": "pg_src"}, {"offset": 6, "limit": 2})
        checks.ok("database outage is reported as a connection error",
                  r.get("ok") is False and r["error"]["code"] in
                  ("database_connection", "feed_unavailable", "connector_timeout"), r)
        run(["docker", "start", pg])
        deadline = time.monotonic() + 60
        while not pg_ready(pg) and time.monotonic() < deadline:
            time.sleep(0.5)
        checks.ok("database restarts", pg_ready(pg))
        r = p.call("read", {"profile": "pg_src"}, {"offset": 6, "limit": 2})
        checks.ok("adapter reconnects at the same offset", r.get("ok") and
                  r["result"]["records"] == [] and r["result"]["next"] == 6, r)
        services.psql(pg, sql="INSERT INTO public.orders VALUES (5,'west',500)")
        r = p.call("read", {"profile": "pg_src"}, {"offset": 6, "limit": 10})
        checks.ok("no gap or duplicate after reconnect", r.get("ok") and
                  [x["seq"] for x in r["result"]["records"]] == [6] and
                  r["result"]["records"][0]["event"]["op"] == "INSERT" and
                  r["result"]["records"][0]["event"]["after"]["id"] == 5 and
                  r["result"]["next"] == 7, r)

        # 5. Dangerous DDL: TRUNCATE is rejected by the trigger and leaves the feed usable.
        code, output = psql_raw(pg, "TRUNCATE public.orders")
        checks.ok("TRUNCATE is rejected with rebase required", code != 0 and
                  "rebase required" in output, output[:400])
        status = services.psql(pg, sql="SELECT valid, next_seq FROM flowra_cdc.status").strip()
        count = services.psql(pg, sql="SELECT count(*) FROM public.orders").strip()
        checks.ok("rejected TRUNCATE changed neither feed nor rows", status == "t|7" and count == "4",
                  f"{status} rows={count}")

        # 6. Incompatible schema change invalidates the feed; reads and snapshots stop.
        services.psql(pg, sql="ALTER TABLE public.orders ADD COLUMN note text")
        r = p.call("read", {"profile": "pg_src"}, {"offset": 0, "limit": 2})
        checks.ok("schema change blocks reads", r.get("ok") is False and
                  r["error"]["code"] == "schema_changed", r)
        r = p.call("snapshot", {"profile": "pg_src"}, {"offset": 0, "limit": 2})
        checks.ok("schema change blocks snapshot staging", r.get("ok") is False and
                  r["error"]["code"] == "schema_changed", r)

        # 7. Explicit rebase: a reviewed operator action installs a new snapshot boundary.
        rebase = services.psql(
            pg, sql="SELECT flowra_cdc.rebase('public.orders'::regclass)").strip()
        payload = json.loads(rebase)
        checks.ok("rebase records a new floor and snapshot boundary",
                  payload.get("floorSeq") == 7 and payload.get("nextSeq") == 11 and
                  payload.get("rows") == 4, payload)
        status = services.psql(pg, sql="SELECT valid, floor_seq, next_seq FROM flowra_cdc.status").strip()
        checks.ok("feed is valid again after rebase", status == "t|7|11", status)
        r = p.call("read", {"profile": "pg_src"}, {"offset": 6, "limit": 2})
        checks.ok("reader below the new floor gets offset_gap", r.get("ok") is False and
                  r["error"]["code"] == "offset_gap", r)
        r = p.call("read", {"profile": "pg_src"}, {"offset": 7, "limit": 10})
        checks.ok("repaired snapshot starts at the new floor", r.get("ok") and
                  [x["seq"] for x in r["result"]["records"]] == [7, 8, 9, 10] and
                  [x["event"]["op"] for x in r["result"]["records"]] == ["SNAPSHOT"] * 4 and
                  [x["event"]["after"]["id"] for x in r["result"]["records"]] == [1, 2, 4, 5] and
                  [x["event"]["after"]["amount"] for x in r["result"]["records"]] == [100, 255, 400, 500] and
                  all("note" in x["event"]["after"] for x in r["result"]["records"]) and
                  r["result"]["next"] == 11, r)
        services.psql(pg, sql="INSERT INTO public.orders VALUES (6,'north',600)")
        r = p.call("read", {"profile": "pg_src"}, {"offset": 11, "limit": 10})
        checks.ok("changes continue after the repaired snapshot", r.get("ok") and
                  [x["seq"] for x in r["result"]["records"]] == [11] and
                  r["result"]["records"][0]["event"]["op"] == "INSERT" and
                  r["result"]["records"][0]["event"]["after"]["id"] == 6 and
                  r["result"]["next"] == 12, r)
        old_rows = services.psql(
            pg, sql="SELECT count(*) FROM flowra_cdc.changes WHERE seq < 7").strip()
        checks.ok("changes below the floor remain as audit evidence", old_rows == "7", old_rows)
        r = p.call("snapshot", {"profile": "pg_src"}, {"offset": 7, "limit": 2})
        checks.ok("repaired snapshot stages a new bounded batch", r.get("ok") and
                  r["result"]["snapshot"]["rows"] == 2 and r["result"]["snapshot"]["offset"] == 7 and
                  r["result"]["snapshot"]["next"] == 9, r)

        # 8. TLS and production host policy stay enforced for the repaired feed.
        r = p.call("read", {"profile": "pg_wrong_ca"}, {"offset": 7, "limit": 1})
        checks.ok("wrong CA is rejected", r.get("ok") is False and
                  r["error"]["code"] == "database_connection", r)
        r = p.call("read", {"profile": "pg_loopback"}, {"offset": 7, "limit": 1})
        checks.ok("production rejects loopback hosts", r.get("ok") is False and
                  r["error"]["code"] == "invalid_endpoint", r)

        summary.update(ok=True, checks=checks.passed,
                       durationSeconds=round(time.monotonic() - started, 1),
                       services={"postgres": ips["pg"], "network": services.name})
        print(json.dumps({"ok": True, "checks": len(checks.passed),
                          "durationSeconds": summary["durationSeconds"]}))
    finally:
        for plugin in native:
            plugin.close()
        if not summary.get("ok"):
            summary["checks"] = checks.passed
        path = os.environ.get("FLOWRA_F18_SUMMARY")
        if path:
            Path(path).write_text(json.dumps(summary, indent=1) + "\n")
        services.close()


if __name__ == "__main__":
    main()
