"""Flowra SDK v1 trusted sink. MySQL 8.0 idempotent batch writer (local dev)."""
import contextlib
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import sys

import pymysql


OUTPUT = {"level": "end_to_end_exactly_once", "scope": "single_table_batch"}
STATE_TABLE = "_flowra_sink_state"
BATCH_TABLE = "_flowra_sink_batches"
SCHEMA_TABLE = "_flowra_sink_schema"
INTEGERS = {"tinyint", "smallint", "mediumint", "int", "bigint"}
STRINGS = {"varchar", "char", "decimal", "date", "datetime", "timestamp"}
CANON_KEYS = ("name", "type", "native", "nullable", "primary")


class Failure(Exception):
    def __init__(self, code, path="/config/profile", message=None):
        self.code, self.path, self.message = code, path, message


def require(ok, code, path="/config/profile", message=None):
    if not ok:
        raise Failure(code, path, message)


def encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"),
                      allow_nan=False, default=str).encode()


def digest(value):
    return hashlib.sha256(encode(value)).hexdigest()


def identifier(name):
    require(isinstance(name, str) and re.fullmatch(r"[a-zA-Z0-9_$]{1,64}", name),
            "invalid_identifier", "/config/profile")
    return f"`{name}`"


def validate_policy(value):
    require(value in ("block", "additive"), "invalid_schema_policy", "/config/schema_policy")


def validate_batch(params):
    require(isinstance(params, dict) and set(params) == {"batch"}, "invalid_batch_handle",
            "/input/batch")
    batch = params["batch"]
    require(isinstance(batch, str) and re.fullmatch(r"[0-9a-f]{32}", batch),
            "invalid_batch_handle", "/input/batch")
    return batch


def profile_for(name):
    require(isinstance(name, str) and re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", name),
            "invalid_profile", "/config/profile")
    with open(os.environ["FLOWRA_SINK_PROFILES"], "rb") as stream:
        data = stream.read(65537)
    require(len(data) <= 65536, "invalid_profiles")
    profile = json.loads(data).get(name)
    require(profile and set(profile) == {"user", "password", "port", "database", "sourceStage"}
            and type(profile["port"]) is int and 1 <= profile["port"] <= 65535
            and all(isinstance(profile[key], str) and profile[key]
                    for key in ("user", "password", "database", "sourceStage"))
            and Path(profile["sourceStage"]).is_absolute(), "profile_unavailable")
    return profile


def canonical(columns):
    return [{key: (col[key].lower() if key == "native" else col[key]) for key in CANON_KEYS}
            for col in columns]


def load_source(profile, handle):
    path = Path(profile["sourceStage"]) / "snapshots.sqlite"
    require(path.is_file(), "source_stage_missing", "/config/profile")
    try:
        db = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)
    except sqlite3.Error:
        raise Failure("source_stage_missing", "/config/profile")
    with contextlib.closing(db):
        exists = db.execute("SELECT name FROM sqlite_master WHERE type='table' "
                            "AND name IN ('cdc_batches','plans','schemas')").fetchall()
        names = {row[0] for row in exists}
        require({"cdc_batches", "plans"} <= names, "source_stage_missing", "/config/profile")
        saved = db.execute("SELECT body,digest FROM cdc_batches WHERE handle=?",
                           (handle,)).fetchone()
        require(saved, "source_batch_missing", "/input/batch")
        require(hashlib.sha256(saved[0]).hexdigest() == saved[1],
                "source_batch_corrupt", "/input/batch")
        batch = json.loads(saved[0])
        require(batch.get("handle") == handle, "source_batch_corrupt", "/input/batch")
        saved_plan = db.execute("SELECT body,digest FROM plans WHERE id=?",
                                (batch.get("snapshotId"),)).fetchone()
        require(saved_plan, "source_plan_corrupt", "/input/batch")
        require(hashlib.sha256(saved_plan[0]).hexdigest() == saved_plan[1]
                == batch.get("planDigest"), "source_plan_corrupt", "/input/batch")
        plan = json.loads(saved_plan[0])
        identity = plan.get("identity", {})
        require("schemas" in names, "source_schema_missing", "/input/batch")
        saved_schema = db.execute("SELECT body,digest FROM schemas WHERE id=?",
                                  (batch.get("snapshotId"),)).fetchone()
        require(saved_schema, "source_schema_missing", "/input/batch")
        require(hashlib.sha256(saved_schema[0]).hexdigest() == saved_schema[1],
                "source_schema_corrupt", "/input/batch")
        columns = canonical(json.loads(saved_schema[0]))
        require(0 < len(columns) <= 256, "source_schema_corrupt", "/input/batch")
        column_names = [col["name"] for col in columns]
        require(len(set(column_names)) == len(column_names)
                and all(isinstance(col["name"], str) and re.fullmatch(
                    r"[a-zA-Z0-9_$]{1,64}", col["name"]) for col in columns)
                and all(isinstance(col["nullable"], bool) and isinstance(col["primary"], bool)
                        and col["type"] in ("integer", "string") for col in columns),
                "source_schema_corrupt", "/input/batch")
        require(isinstance(batch.get("table"), str) and batch["table"] == identity.get("table")
                and batch.get("schemaDigest") == identity.get("schema")
                and batch.get("planDigest") == saved_plan[1], "source_plan_corrupt", "/input/batch")
        require(re.fullmatch(r"[a-zA-Z0-9_$]{1,64}", batch["table"]),
                "source_plan_corrupt", "/input/batch")
        require(identity.get("key") in column_names, "source_plan_corrupt", "/input/batch")
        require([col["name"] for col in columns if col["primary"]] == [identity.get("key")],
                "source_schema_corrupt", "/input/batch")
        base = batch.get("base")
        require(isinstance(base, dict) and isinstance(base.get("handle"), str)
                and isinstance(base.get("rowCount"), int) and base["rowCount"] >= 0
                and isinstance(batch.get("parent"), (str, type(None)))
                and isinstance(batch.get("transactions"), int) and batch["transactions"] >= 0
                and isinstance(batch.get("changes"), int) and batch["changes"] >= 0,
                "source_batch_corrupt", "/input/batch")
        if batch["parent"] is None:
            require(batch["handle"] == base["handle"], "source_batch_corrupt", "/input/batch")
        rows = []
        if batch["parent"] is None:
            count = 0
            for (data,) in db.execute("SELECT data FROM cdc_rows WHERE handle=?", (handle,)):
                row = json.loads(data)
                require(isinstance(row, dict) and list(row.keys()) == column_names,
                        "source_batch_corrupt", "/input/batch")
                rows.append(row)
                count += 1
                require(count <= 1_000_000, "source_batch_corrupt", "/input/batch")
            require(count == base["rowCount"], "source_batch_corrupt", "/input/batch")
        else:
            changes = []
            for tx, seq, data in db.execute(
                    "SELECT tx,seq,data FROM cdc_changes WHERE handle=? AND covered=0 "
                    "ORDER BY tx,seq", (handle,)):
                change = json.loads(data)
                for side in ("before", "after"):
                    if change.get(side) is not None:
                        part = change[side]
                        require(isinstance(part, list) and len(part) == 2
                                and isinstance(part[1], dict)
                                and list(part[1].keys()) == column_names,
                                "source_batch_corrupt", "/input/batch")
                changes.append((tx, seq, change))
            require(len(changes) == batch["changes"], "source_batch_corrupt", "/input/batch")
            require(len({tx for tx, _, _ in changes}) == batch["transactions"],
                    "source_batch_corrupt", "/input/batch")
            rows = changes
        return batch, identity, columns, rows, saved[1]


def connect(profile):
    return pymysql.connect(host="127.0.0.1", port=profile["port"], user=profile["user"],
                           password=profile["password"], database=profile["database"],
                           charset="utf8mb4", autocommit=True, connect_timeout=3,
                           read_timeout=10, write_timeout=5, local_infile=False)


def check_version(cur):
    cur.execute("SELECT VERSION()")
    row = cur.fetchone()
    version = row[0] if isinstance(row, tuple) else row["VERSION()"]
    require(isinstance(version, str) and version.startswith("8.0."), "unsupported_mysql_version")


def table_exists(cur, name):
    cur.execute("SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() "
                "AND BINARY TABLE_NAME=%s", (name,))
    return cur.fetchone() is not None


def introspect(cur, table):
    cur.execute("SELECT ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() "
                "AND BINARY TABLE_NAME=%s", (table,))
    row = cur.fetchone()
    engine = row[0] if isinstance(row, tuple) else (row["ENGINE"] if row else None)
    if row is None:
        raise Failure("target_table_missing", "/config/profile", f"table {table} not found")
    require(engine == "InnoDB", "target_engine_unsupported", "/config/profile")
    cur.execute("SELECT COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, IS_NULLABLE, COLUMN_DEFAULT, EXTRA "
                "FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() "
                "AND BINARY TABLE_NAME=%s ORDER BY ORDINAL_POSITION LIMIT 257", (table,))
    raw = cur.fetchall()
    require(0 < len(raw) <= 256, "target_schema_unsupported", "/config/profile")
    cur.execute("SELECT COLUMN_NAME FROM information_schema.STATISTICS WHERE "
                "TABLE_SCHEMA=DATABASE() AND BINARY TABLE_NAME=%s AND INDEX_NAME='PRIMARY' "
                "ORDER BY SEQ_IN_INDEX", (table,))
    primary = {r[0] if isinstance(r, tuple) else r["COLUMN_NAME"] for r in cur.fetchall()}
    columns = []
    for row in raw:
        name, data_type, column_type, nullable, default, extra = (
            row["COLUMN_NAME"], row["DATA_TYPE"], row["COLUMN_TYPE"], row["IS_NULLABLE"],
            row["COLUMN_DEFAULT"], row["EXTRA"])
        require(isinstance(name, str) and re.fullmatch(r"[a-zA-Z0-9_$]{1,64}", name),
                "target_schema_unsupported", "/config/profile")
        kind = "integer" if data_type in INTEGERS else (
            "string" if data_type in STRINGS else data_type)
        generated = "auto_increment" in extra.lower()
        has_default = (str(nullable).upper() == "YES" or default is not None
                       or generated or "default_generated" in extra.lower())
        columns.append({
            "name": name, "type": kind, "native": column_type.lower(),
            "nullable": str(nullable).upper() == "YES", "primary": name in primary,
            "has_default": has_default, "auto_increment": generated,
        })
    require(any(col["primary"] for col in columns), "target_schema_unsupported", "/config/profile")
    return columns


def classify(old, target):
    new = canonical(target)
    if new == old:
        return None
    old_names = [col["name"] for col in old]
    new_names = [col["name"] for col in new]
    old_map = {col["name"]: col for col in old}
    new_map = {col["name"]: col for col in new}
    old_pk = [name for name in old_names if old_map[name]["primary"]]
    new_pk = [name for name in new_names if new_map[name]["primary"]]
    if old_pk != new_pk:
        return "dangerous", "primary_key_changed", f"primary key changed from {old_pk} to {new_pk}"
    removed = [name for name in old_names if name not in new_map]
    if removed:
        return "dangerous", "column_removed", f"removed columns: {', '.join(removed)}"
    changed = [name for name in old_names
               if name in new_map and old_map[name] != new_map[name]]
    if changed:
        return "dangerous", "column_changed", f"changed columns: {', '.join(changed)}"
    if [name for name in old_names if name in new_map] != [
            name for name in new_names if name in old_map]:
        return "dangerous", "column_reordered", "existing columns changed order"
    added = [name for name in new_names if name not in old_map]
    if added:
        meta = {col["name"]: col for col in target}
        unsafe = [name for name in added
                  if meta[name]["primary"] or meta[name]["auto_increment"]
                  or not (meta[name]["nullable"] or meta[name]["has_default"])]
        if unsafe:
            return "dangerous", "incompatible_added_column", (
                f"added columns lack a safe default: {', '.join(unsafe)}")
        return "additive", "columns_added", f"added nullable/default columns: {', '.join(added)}"
    return None


def ensure_ledger(db):
    with db.cursor() as cur:
        cur.execute(f"""
            CREATE TABLE IF NOT EXISTS {STATE_TABLE} (
                sink_id VARCHAR(191) NOT NULL PRIMARY KEY,
                seq BIGINT UNSIGNED NOT NULL,
                head CHAR(32) NOT NULL,
                schema_version INT UNSIGNED NOT NULL,
                schema_digest CHAR(64) NOT NULL,
                schema_json MEDIUMTEXT NOT NULL,
                updated_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
                    ON UPDATE CURRENT_TIMESTAMP(6)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin""")
        cur.execute(f"""
            CREATE TABLE IF NOT EXISTS {BATCH_TABLE} (
                sink_id VARCHAR(191) NOT NULL,
                seq BIGINT UNSIGNED NOT NULL,
                handle CHAR(32) NOT NULL,
                parent_handle CHAR(32) NULL,
                digest CHAR(64) NOT NULL,
                kind VARCHAR(16) NOT NULL,
                rows_affected BIGINT UNSIGNED NOT NULL,
                written BIGINT UNSIGNED NOT NULL,
                deleted BIGINT UNSIGNED NOT NULL,
                transactions INT UNSIGNED NOT NULL,
                schema_version INT UNSIGNED NOT NULL,
                applied_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
                PRIMARY KEY (sink_id, seq),
                UNIQUE KEY uq_flowra_sink_handle (sink_id, handle)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin""")
        cur.execute(f"""
            CREATE TABLE IF NOT EXISTS {SCHEMA_TABLE} (
                sink_id VARCHAR(191) NOT NULL,
                change_id BIGINT UNSIGNED NOT NULL,
                version INT UNSIGNED NOT NULL,
                classification VARCHAR(32) NOT NULL,
                decision VARCHAR(16) NOT NULL,
                before_digest CHAR(64) NOT NULL,
                after_digest CHAR(64) NOT NULL,
                detail VARCHAR(500) NOT NULL,
                detected_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
                PRIMARY KEY (sink_id, change_id)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin""")


def commit_batch(db):
    db.commit()


def upsert_sql(table_quoted, names, key):
    columns = ",".join(identifier(name) for name in names)
    marks = ",".join(["%s"] * len(names))
    updates = ",".join(f"{identifier(name)}=VALUES({identifier(name)})"
                       for name in names if name != key)
    if not updates:
        updates = f"{identifier(key)}={identifier(key)}"
    return f"INSERT INTO {table_quoted} ({columns}) VALUES ({marks}) ON DUPLICATE KEY UPDATE {updates}"


def insert_schema_row(cur, sink_id, version, classification, decision,
                      before_digest, after_digest, detail):
    cur.execute(f"SELECT COALESCE(MAX(change_id),0)+1 FROM {SCHEMA_TABLE} WHERE sink_id=%s",
                (sink_id,))
    row = cur.fetchone()
    change_id = int(row[0] if isinstance(row, tuple) else row["COALESCE(MAX(change_id),0)+1"])
    cur.execute(f"INSERT INTO {SCHEMA_TABLE} (sink_id,change_id,version,classification,decision,"
                "before_digest,after_digest,detail) VALUES (%s,%s,%s,%s,%s,%s,%s,%s)",
                (sink_id, change_id, version, classification, decision,
                 before_digest, after_digest, detail[:500]))
    return change_id


def sink_result(batch, table, seq, kind, applied, already, rows, written, deleted,
                transactions, version, schema_digest):
    return {"sink": {
        "table": table, "handle": batch["handle"], "parent": batch["parent"],
        "seq": seq, "kind": kind, "applied": applied, "alreadyApplied": already,
        "rows": rows, "written": written, "deleted": deleted,
        "transactions": transactions, "schemaVersion": version,
        "schemaDigest": schema_digest, "output": dict(OUTPUT),
    }}


def apply(request, rebaseline=False):
    config, params = request["config"], request["input"]
    policy = config.get("schema_policy", "block")
    validate_policy(policy)
    handle = validate_batch(params)
    profile = profile_for(config.get("profile"))
    batch, identity, source_cols, rows, batch_digest = load_source(profile, handle)
    table, key = batch["table"], identity["key"]
    require(table not in (STATE_TABLE, BATCH_TABLE, SCHEMA_TABLE),
            "source_plan_corrupt", "/input/batch")
    names = [col["name"] for col in source_cols]
    table_quoted = identifier(table)
    key_quoted = identifier(key)
    sink_id = f"{profile['database']}.{table}"
    lock_name = "flowra_sink_" + hashlib.sha256(sink_id.encode()).hexdigest()[:40]
    with connect(profile) as db:
        with db.cursor(pymysql.cursors.DictCursor) as cur:
            check_version(cur)
            introspect(cur, table)
        with db.cursor() as cur:
            cur.execute("SELECT GET_LOCK(%s, 5)", (lock_name,))
            got = cur.fetchone()[0]
        require(got == 1, "lock_timeout")
        committed = False
        try:
            ensure_ledger(db)
            db.autocommit(False)
            try:
                with db.cursor(pymysql.cursors.DictCursor) as cur:
                    cur.execute("START TRANSACTION")
                    cur.execute(f"SELECT * FROM {STATE_TABLE} WHERE sink_id=%s FOR UPDATE",
                                (sink_id,))
                    state = cur.fetchone()
                    cur.execute(f"SELECT * FROM {BATCH_TABLE} WHERE sink_id=%s AND handle=%s",
                                (sink_id, handle))
                    existing = cur.fetchone()
                    if existing is not None:
                        require(existing["digest"] == batch_digest,
                                "source_batch_corrupt", "/input/batch")
                        if state is not None and state["head"] == handle \
                                and existing["seq"] == state["seq"]:
                            db.rollback()
                            return sink_result(
                                batch, table, int(existing["seq"]), existing["kind"], False, True,
                                int(existing["rows_affected"]), int(existing["written"]),
                                int(existing["deleted"]), int(existing["transactions"]),
                                int(existing["schema_version"]), state["schema_digest"])
                        db.rollback()
                        raise Failure("stale_batch", "/input/batch",
                                      f"batch {handle} was already applied before the current head")
                    if state is None:
                        require(batch["parent"] is None, "batch_out_of_order", "/input/batch",
                                "the base batch must be applied before incremental batches")
                        next_seq = 1
                        next_version = 1
                        contract = None
                        before_digest = None
                        pending_schema = None
                    else:
                        if rebaseline:
                            require(batch["parent"] is None, "invalid_batch_handle",
                                    "/input/batch", "rebase requires a base batch")
                            next_seq = int(state["seq"]) + 1
                            next_version = int(state["schema_version"])
                            contract = canonical(json.loads(state["schema_json"]))
                            before_digest = state["schema_digest"]
                            pending_schema = None
                        elif batch["parent"] != state["head"]:
                            known = False
                            if batch["parent"] is not None:
                                cur.execute(f"SELECT 1 FROM {BATCH_TABLE} WHERE sink_id=%s "
                                            "AND handle=%s", (sink_id, batch["parent"]))
                                known = cur.fetchone() is not None
                            db.rollback()
                            code = "stale_batch" if known or batch["parent"] is None \
                                else "batch_out_of_order"
                            raise Failure(code, "/input/batch",
                                          f"batch parent does not equal the current ledger head")
                        if not rebaseline:
                            next_seq = int(state["seq"]) + 1
                            next_version = int(state["schema_version"])
                            contract = canonical(json.loads(state["schema_json"]))
                            before_digest = state["schema_digest"]
                            pending_schema = None
                    cur.execute(f"SELECT 1 FROM {table_quoted} LIMIT 0")
                    target = introspect(cur, table)
                    current = canonical(target)
                    current_digest = digest(current)
                    if contract is None:
                        require(current == source_cols, "schema_mismatch", "/config/profile",
                                "target table columns do not match the source schema")
                        new_contract = current
                        pending_schema = ("initial", "initial", current_digest,
                                          "initial schema contract")
                    else:
                        change = classify(contract, target)
                        if change is None:
                            new_contract = contract
                        else:
                            classification, detail_code, detail_text = change
                            if classification == "additive" and policy == "additive":
                                next_version += 1
                                new_contract = current
                                pending_schema = ("additive", "columns_added", current_digest,
                                                  detail_text)
                            else:
                                cur.execute(f"SELECT change_id,before_digest,after_digest "
                                            f"FROM {SCHEMA_TABLE} WHERE sink_id=%s AND decision="
                                            "'blocked' ORDER BY change_id DESC LIMIT 1", (sink_id,))
                                last = cur.fetchone()
                                if last is not None and last["before_digest"] == before_digest \
                                        and last["after_digest"] == current_digest:
                                    change_id = int(last["change_id"])
                                    db.rollback()
                                else:
                                    change_id = insert_schema_row(
                                        cur, sink_id, next_version, detail_code, "blocked",
                                        before_digest, current_digest,
                                        f"{detail_code}: {detail_text}")
                                    db.commit()
                                raise Failure("schema_change_blocked", "/config/profile",
                                              f"{detail_code}: {detail_text} "
                                              f"(change {change_id}, policy {policy})")
                    if pending_schema is not None:
                        _, detail_code, after_digest, detail = pending_schema
                        decision = "applied"
                        insert_schema_row(cur, sink_id, next_version, detail_code,
                                          decision, before_digest or current_digest,
                                          after_digest, detail)
                    written = deleted = 0
                    if batch["parent"] is None:
                        cur.execute(f"DROP TEMPORARY TABLE IF EXISTS _flowra_sink_keys")
                        cur.execute("CREATE TEMPORARY TABLE _flowra_sink_keys "
                                    "(pk DECIMAL(20,0) PRIMARY KEY) ENGINE=InnoDB")
                        for start in range(0, len(rows), 500):
                            chunk = rows[start:start + 500]
                            cur.executemany("INSERT INTO _flowra_sink_keys (pk) VALUES (%s)",
                                            [(row[key],) for row in chunk])
                        cur.execute(f"DELETE t FROM {table_quoted} AS t LEFT JOIN "
                                    "_flowra_sink_keys AS k ON t." + key_quoted +
                                    " = k.pk WHERE k.pk IS NULL")
                        deleted = max(int(cur.rowcount), 0)
                        sql = upsert_sql(table_quoted, names, key)
                        for start in range(0, len(rows), 500):
                            chunk = rows[start:start + 500]
                            cur.executemany(sql, [tuple(row[name] for name in names)
                                                  for row in chunk])
                        written = len(rows)
                        transactions = 0
                    else:
                        sql = upsert_sql(table_quoted, names, key)
                        for _, _, change in rows:
                            before, after = change.get("before"), change.get("after")
                            if before is not None:
                                cur.execute(f"DELETE FROM {table_quoted} WHERE {key_quoted}=%s",
                                            (before[1][key],))
                                deleted += 1
                            if after is not None:
                                cur.execute(sql, tuple(after[1][name] for name in names))
                                written += 1
                        transactions = int(batch["transactions"])
                    cur.execute(f"INSERT INTO {BATCH_TABLE} (sink_id,seq,handle,parent_handle,"
                                "digest,kind,rows_affected,written,deleted,transactions,"
                                "schema_version) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                                (sink_id, next_seq, handle, batch["parent"], batch_digest,
                                 "base" if batch["parent"] is None else "incremental",
                                 len(rows), written, deleted, transactions, next_version))
                    schema_json = encode(new_contract).decode()
                    if state is None:
                        cur.execute(f"INSERT INTO {STATE_TABLE} (sink_id,seq,head,schema_version,"
                                    "schema_digest,schema_json) VALUES (%s,%s,%s,%s,%s,%s)",
                                    (sink_id, next_seq, handle, next_version, current_digest,
                                     schema_json))
                    else:
                        cur.execute(f"UPDATE {STATE_TABLE} SET seq=%s,head=%s,schema_version=%s,"
                                    "schema_digest=%s,schema_json=%s WHERE sink_id=%s",
                                    (next_seq, handle, next_version, current_digest,
                                     schema_json, sink_id))
                    commit_batch(db)
                    committed = True
                    return sink_result(batch, table, next_seq,
                                       "base" if batch["parent"] is None else "incremental",
                                       True, False, len(rows), written, deleted, transactions,
                                       next_version, current_digest)
            except BaseException:
                if not committed:
                    with contextlib.suppress(Exception):
                        db.rollback()
                raise
            finally:
                with contextlib.suppress(Exception):
                    db.autocommit(True)
        finally:
            with contextlib.suppress(Exception), db.cursor() as cur:
                cur.execute("SELECT RELEASE_LOCK(%s)", (lock_name,))


def inspect(request):
    config, params = request["config"], request["input"]
    validate_policy(config.get("schema_policy", "block"))
    handle = validate_batch(params)
    profile = profile_for(config.get("profile"))
    batch, _, source_cols, _, _ = load_source(profile, handle)
    table, sink_id = batch["table"], f"{profile['database']}.{batch['table']}"
    with connect(profile) as db:
        with db.cursor(pymysql.cursors.DictCursor) as cur:
            check_version(cur)
            target = introspect(cur, table)
            current = canonical(target)
            current_digest = digest(current)
            state = existing = None
            if table_exists(cur, STATE_TABLE):
                cur.execute(f"SELECT * FROM {STATE_TABLE} WHERE sink_id=%s", (sink_id,))
                state = cur.fetchone()
                cur.execute(f"SELECT * FROM {BATCH_TABLE} WHERE sink_id=%s AND handle=%s",
                            (sink_id, handle))
                existing = cur.fetchone()
            if state is None:
                schema_status = "uninitialized" if current == source_cols else "mismatch"
                contract_digest = None
                schema_version = 0
                classification = detail = None
            else:
                contract = canonical(json.loads(state["schema_json"]))
                contract_digest = state["schema_digest"]
                schema_version = int(state["schema_version"])
                if current == contract:
                    schema_status, classification, detail = "in_sync", None, None
                else:
                    change = classify(contract, target)
                    if change is None:
                        schema_status, classification, detail = "in_sync", None, None
                    else:
                        schema_status = "additive" if change[0] == "additive" else "blocked"
                        classification, detail = change[1], change[2]
            if state is None:
                batch_status = "next" if batch["parent"] is None else "out_of_order"
            elif state["head"] == handle:
                batch_status = "already_applied"
            elif existing is not None:
                batch_status = "stale"
            elif batch["parent"] == state["head"]:
                batch_status = "next"
            elif batch["parent"] is None:
                batch_status = "stale"
            else:
                cur.execute(f"SELECT 1 FROM {BATCH_TABLE} WHERE sink_id=%s AND handle=%s",
                            (sink_id, batch["parent"]))
                batch_status = "stale" if cur.fetchone() is not None else "out_of_order"
            return {"sink": {
                "table": table, "batch": handle, "schemaStatus": schema_status,
                "schemaClassification": classification, "schemaDetail": detail,
                "schemaVersion": schema_version, "schemaDigest": current_digest,
                "contractDigest": contract_digest, "sourceSchemaDigest": digest(source_cols),
                "schemaPolicy": config.get("schema_policy", "block"),
                "batchStatus": batch_status,
                "ledger": None if state is None else {
                    "seq": int(state["seq"]), "head": state["head"]},
                "output": dict(OUTPUT),
            }}


def test(request):
    config, params = request["config"], request["input"]
    validate_policy(config.get("schema_policy", "block"))
    require(isinstance(params, dict) and set(params) <= {"table"}, "invalid_input", "/input")
    table = params.get("table")
    if table is not None:
        require(isinstance(table, str), "invalid_input", "/input/table")
        identifier(table)
    profile = profile_for(config.get("profile"))
    with connect(profile) as db:
        with db.cursor(pymysql.cursors.DictCursor) as cur:
            check_version(cur)
            cur.execute("SELECT VERSION() AS version, DATABASE() AS db")
            info = cur.fetchone()
            exists = False
            columns = []
            has_rows = False
            ledger = None
            if table is not None:
                exists = table_exists(cur, table)
                if exists:
                    columns = [{key: col[key] for key in
                                ("name", "type", "native", "nullable", "primary")}
                               for col in introspect(cur, table)]
                    cur.execute(f"SELECT EXISTS(SELECT 1 FROM {identifier(table)} LIMIT 1) AS present")
                    has_rows = bool(cur.fetchone()["present"])
                    if table_exists(cur, STATE_TABLE):
                        cur.execute(f"SELECT seq,head,schema_version,schema_digest FROM {STATE_TABLE} "
                                    "WHERE sink_id=%s",
                                    (f"{profile['database']}.{table}",))
                        state = cur.fetchone()
                        if state is not None:
                            ledger = {"seq": int(state["seq"]), "head": state["head"],
                                      "schemaVersion": int(state["schema_version"]),
                                      "schemaDigest": state["schema_digest"]}
            return {"sink": {
                "connected": True, "serverVersion": info["version"], "database": info["db"],
                "table": table, "tableExists": exists, "columns": columns,
                "hasExistingRows": has_rows, "ledger": ledger, "output": dict(OUTPUT),
            }}


def run(request):
    require(request["apiVersion"] == "v1", "unsupported_api")
    operation, config, params = request["operation"], request["config"], request["input"]
    require(isinstance(config, dict) and isinstance(params, dict), "invalid_input", "/input")
    if operation == "apply":
        return apply(request)
    if operation == "rebase":
        return apply(request, rebaseline=True)
    if operation == "inspect":
        return inspect(request)
    require(operation == "test", "unsupported_operation", "/operation")
    return test(request)


def main():
    os.umask(0o077)
    try:
        request = json.load(sys.stdin.buffer)
        result = run(request)
        output = encode(dict(apiVersion="v1", ok=True, result=result))
        require(len(output) <= 8192, "response_too_large")
        sys.stdout.buffer.write(output)
        return
    except Failure as error:
        failure = error
    except pymysql.MySQLError as error:
        code = {1045: "authentication_failed", 1044: "permission_denied", 1142: "permission_denied",
                1143: "permission_denied", 1227: "permission_denied", 1146: "target_table_missing",
                2003: "connection_failed", 2013: "connection_lost", 1205: "lock_timeout",
                1213: "deadlock", 1366: "target_data_error", 1406: "target_value_too_long",
                1264: "target_out_of_range"}.get(error.args[0], "sink_mysql_error")
        path = "/config/profile"
        failure = Failure(code, path, f"mysql error {error.args[0]}")
    except (OSError, sqlite3.Error):
        failure = Failure("source_storage_error")
    except (ValueError, TypeError, KeyError):
        failure = Failure("invalid_source_data", "/input/batch")
    error = dict(code=failure.code, path=failure.path)
    if failure.message:
        error["message"] = str(failure.message)[:400]
    sys.stdout.buffer.write(encode(dict(apiVersion="v1", ok=False, error=error)))


if __name__ == "__main__":
    main()
