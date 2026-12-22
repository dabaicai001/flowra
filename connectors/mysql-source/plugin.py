"""Flowra SDK v1 trusted source. Local MySQL 8.0, single integer primary key."""
import contextlib
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import sys
import uuid

import pymysql


class Failure(Exception):
    def __init__(self, code, path="/config/profile"):
        self.code, self.path = code, path


def require(ok, code, path="/config/profile"):
    if not ok:
        raise Failure(code, path)


def encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"),
                      allow_nan=False, default=str).encode()


def digest(value):
    return hashlib.sha256(encode(value)).hexdigest()


def identifier(name):
    require(re.fullmatch(r"[a-zA-Z0-9_$]{1,64}", name), "invalid_identifier", "/config/table")
    return f"`{name}`"


def profile_for(name):
    require(re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", name), "invalid_profile")
    with open(os.environ["FLOWRA_SOURCE_PROFILES"], "rb") as stream:
        data = stream.read(65537)
    require(len(data) <= 65536, "invalid_profiles")
    profile = json.loads(data).get(name)
    require(profile and set(profile) == {"user", "password", "port", "database", "stage"}
            and type(profile["port"]) is int and 1 <= profile["port"] <= 65535
            and all(isinstance(profile[key], str) and profile[key]
                    for key in ("user", "password", "database", "stage"))
            and Path(profile["stage"]).is_absolute(), "profile_unavailable")
    return profile


def position(cur):
    cur.execute("SHOW MASTER STATUS")
    row = cur.fetchone()
    require(row and row[1] >= 4, "binlog_unavailable")
    require(not row[2] and not row[3], "binlog_filtered")
    return {"file": row[0], "offset": row[1]}


def preflight(cur):
    cur.execute("SET SESSION time_zone = '+00:00'")
    cur.execute("SET SESSION max_execution_time = 20000")
    cur.execute("SET SESSION lock_wait_timeout = 5")
    cur.execute("""SELECT VERSION(), @@server_uuid, @@log_bin, @@binlog_format,
                   @@binlog_row_image, @@binlog_expire_logs_seconds, @@session.time_zone""")
    version, server, enabled, fmt, image, retention, zone = cur.fetchone()
    require(version.startswith("8.0."), "unsupported_mysql_version")
    require(enabled, "binlog_disabled")
    require(fmt == "ROW", "binlog_not_row")
    require(image == "FULL", "incomplete_row_image")
    require(retention >= 3600, "retention_too_short")
    require(zone == "+00:00", "timezone_not_utc")
    cur.execute("SHOW GRANTS FOR CURRENT_USER")
    grants = set()
    for (statement,) in cur:
        privileges, separator, _ = statement.partition(" ON *.* TO ")
        if separator and privileges.startswith("GRANT "):
            grants.update(privileges[6:].split(", "))
    require("ALL PRIVILEGES" in grants or {"REPLICATION CLIENT", "REPLICATION SLAVE"} <= grants,
            "replication_grants_required")
    return dict(server=server, version=version, format=fmt, rowImage=image,
                retentionSeconds=retention, timeZone=zone, low=position(cur))


INTEGERS = {"tinyint", "smallint", "mediumint", "int", "bigint"}
STRINGS = {"varchar", "char", "decimal", "date", "datetime", "timestamp"}


def describe(cur, table):
    # Take a metadata lock before reading the column definitions. Explicit
    # projections below include invisible columns; SELECT * would omit them.
    cur.execute(f"SELECT * FROM {identifier(table)} LIMIT 0")
    cur.execute("""SELECT ENGINE FROM information_schema.TABLES
                   WHERE TABLE_SCHEMA=DATABASE() AND BINARY TABLE_NAME=%s""", (table,))
    require(cur.fetchone() == ("InnoDB",), "innodb_required", "/config/table")
    cur.execute("""SELECT COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, IS_NULLABLE, COLUMN_KEY,
                          COLLATION_NAME, EXTRA, GENERATION_EXPRESSION
                   FROM information_schema.COLUMNS
                   WHERE TABLE_SCHEMA=DATABASE() AND BINARY TABLE_NAME=%s
                   ORDER BY ORDINAL_POSITION LIMIT 257""", (table,))
    columns = cur.fetchall()
    require(0 < len(columns) <= 256, "unsupported_columns", "/config/table")
    # COLUMN_KEY alone may label a non-null UNIQUE index PRI on a keyless table.
    cur.execute("""SELECT COLUMN_NAME FROM information_schema.STATISTICS
                   WHERE TABLE_SCHEMA=DATABASE() AND BINARY TABLE_NAME=%s
                   AND INDEX_NAME='PRIMARY' ORDER BY SEQ_IN_INDEX""", (table,))
    primary = {row[0] for row in cur}
    keys = [col for col in columns if col[0] in primary]
    require(keys, "primary_key_required", "/config/table")
    require(len(keys) == 1 and keys[0][1] in INTEGERS,
            "single_integer_key_required", "/config/table")
    schema = []
    for name, kind, native, nullable, *_ in columns:
        identifier(name)
        require(kind in INTEGERS | STRINGS, "unsupported_column_type", "/config/table")
        schema.append(dict(name=name, type="integer" if kind in INTEGERS else "string",
                           native=native, nullable=nullable == "YES", primary=name == keys[0][0]))
    return keys[0][0], schema, digest(columns)


def tables(cur, params):
    after = params.get("after", "")
    require(set(params) <= {"after"} and isinstance(after, str) and len(after) <= 64,
            "invalid_table_cursor", "/input")
    cur.execute("""SELECT TABLE_NAME, ENGINE FROM information_schema.TABLES
                   WHERE TABLE_SCHEMA=DATABASE() AND TABLE_TYPE='BASE TABLE'
                   AND BINARY TABLE_NAME > BINARY %s ORDER BY BINARY TABLE_NAME LIMIT 21""",
                (after,))
    rows = cur.fetchall()
    items = [{"table": name, "engine": engine} for name, engine in rows[:20]]
    return {"schema": [{"name": key, "type": "string"} for key in ("table", "engine")],
            "records": items, "tables": [r["table"] for r in items],
            "next": items[-1]["table"] if len(rows) > 20 else None}


def plan_ranges(db, source, key, size, identity, snapshot_id):
    """Durable half-open ranges with unbounded ends, including an empty table."""
    db.execute("CREATE TABLE IF NOT EXISTS plans(id TEXT PRIMARY KEY, body BLOB, digest TEXT)")
    db.execute("BEGIN IMMEDIATE")
    saved = db.execute("SELECT body,digest FROM plans WHERE id=?", (snapshot_id,)).fetchone()
    if saved:
        body, checksum = saved
        require(hashlib.sha256(body).hexdigest() == checksum, "plan_corrupt", "/input/snapshotId")
        plan = json.loads(body)
        require(plan["identity"] == identity, "plan_mismatch", "/input/snapshotId")
    else:
        cuts = []
        with source.cursor(pymysql.cursors.SSCursor) as stream:
            stream.execute(f"SELECT {key} FROM {identifier(identity['table'])} ORDER BY {key}")
            for i, (pk,) in enumerate(stream):
                require(i < 1_000_000, "row_limit_exceeded", "/config/table")
                if i and i % size == 0:
                    require(len(cuts) < 4095, "too_many_shards", "/config/shard_rows")
                    cuts.append(pk)
        plan = dict(identity=identity, cuts=cuts)
        checksum = digest(plan)
        db.execute("INSERT INTO plans VALUES(?,?,?)", (snapshot_id, encode(plan), checksum))
    db.commit()
    return plan["cuts"], checksum


def snapshot(source, cur, profile, identity, key, columns, low, snapshot_id):
    stage = Path(profile["stage"])
    require(stage.is_dir(), "stage_unavailable")
    handle = uuid.uuid4().hex
    with contextlib.closing(sqlite3.connect(stage / "snapshots.sqlite", timeout=4)) as db:
        db.execute("PRAGMA synchronous=FULL")
        cuts, checksum = plan_ranges(db, source, key, identity["shardRows"], identity, snapshot_id)
        db.executescript("""
            CREATE TABLE IF NOT EXISTS snapshots(handle TEXT PRIMARY KEY, metadata BLOB);
            CREATE TABLE IF NOT EXISTS shards(handle TEXT, seq INTEGER, data BLOB,
                PRIMARY KEY(handle,seq)) WITHOUT ROWID;
        """)
        # Commit all pages and the handle together. A crash leaves only the
        # reusable plan. A retry reads every range under a fresh MVCC view.
        with db:
            db.execute("BEGIN IMMEDIATE")
            count = total = page = shard = 0
            buf = bytearray()
            query = f"SELECT {columns} FROM {identifier(identity['table'])} ORDER BY {key}"
            with source.cursor(pymysql.cursors.SSDictCursor) as stream:
                stream.execute(query)
                for row in stream:
                    pk = row[identity["key"]]
                    while shard < len(cuts) and pk >= cuts[shard]:
                        shard += 1
                    line = encode([shard, row]) + b"\n"
                    count += 1
                    total += len(line)
                    require(count <= 1_000_000 and total <= 128 * 1024 * 1024,
                            "snapshot_limit_exceeded", "/config/table")
                    buf.extend(line)
                    if len(buf) >= 256 * 1024:
                        db.execute("INSERT INTO shards VALUES(?,?,?)", (handle, page, bytes(buf)))
                        page += 1
                        buf.clear()
            if buf:
                db.execute("INSERT INTO shards VALUES(?,?,?)", (handle, page, bytes(buf)))
            high = position(cur)
            with source.cursor(pymysql.cursors.SSCursor) as logs:
                logs.execute("SHOW BINARY LOGS")
                retained = False
                for log in logs:
                    if log[0] == low["file"] and log[1] >= low["offset"]:
                        retained = True
            require(retained, "binlog_gap")
            metadata = dict(snapshotId=snapshot_id, handle=handle, planDigest=checksum,
                            schemaDigest=identity["schema"], shardCount=len(cuts) + 1,
                            rowCount=count, low=low, high=high)
            db.execute("INSERT INTO snapshots VALUES(?,?)", (handle, encode(metadata)))
    return {"snapshot": metadata}


def run(request):
    require(request["apiVersion"] == "v1", "unsupported_api")
    op, config, params = request["operation"], request["config"], request["input"] or {}
    table = config.get("table", "")
    size = config["shard_rows"]
    require(type(size) is int and 1 <= size <= 10000, "invalid_shard_size", "/config/shard_rows")
    if table:
        identifier(table)
    else:
        require(op == "discover", "table_required", "/config/table")
    profile = profile_for(config["profile"])
    with pymysql.connect(host="127.0.0.1", port=profile["port"], user=profile["user"],
                         password=profile["password"], database=profile["database"],
                         charset="utf8mb4", autocommit=True, connect_timeout=3,
                         read_timeout=10, write_timeout=5, local_infile=False) as source:
        with source.cursor() as cur:
            info = preflight(cur)
            if not table:
                return dict(tables(cur, params), preflight=info)
            cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            cur.execute("START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY")
            key, schema, fingerprint = describe(cur, table)
            if op == "discover":
                require(not params, "invalid_input", "/input")
                return dict(schema=schema, preflight=info, schemaDigest=fingerprint)
            columns = ",".join(identifier(col["name"]) for col in schema)
            if op == "read":
                limit = params.get("limit", 5)
                require(set(params) <= {"limit", "after"} and type(limit) is int and 1 <= limit <= 20,
                        "invalid_preview_limit", "/input/limit")
                after = params.get("after")
                require(after is None or (isinstance(after, str) and re.fullmatch(r"-?[0-9]{1,20}", after)
                        and -(2**63) <= int(after) < 2**64), "invalid_cursor", "/input/after")
                where = f"WHERE {identifier(key)} > %s" if after is not None else ""
                args = (int(after), limit + 1) if where else (limit + 1,)
                cur.execute(f"SELECT {columns} FROM {identifier(table)} {where} ORDER BY {identifier(key)} LIMIT %s",
                            args)
                names = [col["name"] for col in schema]
                records = [dict(zip(names, row)) for row in cur]
                more = len(records) > limit
                return dict(records=records[:limit], done=not more, preflight=info,
                            next=str(records[limit - 1][key]) if more else None)
            require(op == "snapshot", "unsupported_operation", "/operation")
            identity = dict(encoding=1, server=info["server"], database=profile["database"],
                            table=table, key=key, schema=fingerprint, shardRows=size)
            return snapshot(source, cur, profile, identity, identifier(key), columns,
                            info["low"], params["snapshotId"])


def main():
    os.umask(0o077)
    try:
        request = json.load(sys.stdin.buffer)
        result = run(request)
        output = encode(dict(apiVersion="v1", ok=True, result=result))
        require(len(output) <= 8192, "response_too_large", "/config/table")
        sys.stdout.buffer.write(output)
        return
    except Failure as error:
        failure = error
    except pymysql.MySQLError as error:
        code = {1045: "authentication_failed", 1044: "permission_denied", 1142: "permission_denied",
                1143: "permission_denied", 1227: "permission_denied", 1146: "table_not_found",
                2003: "connection_failed", 2013: "connection_lost", 1205: "lock_timeout",
                3024: "query_timeout"}.get(error.args[0], "mysql_error")
        failure = Failure(code, "/config/table" if error.args[0] == 1146 else "/config/profile")
    except (OSError, sqlite3.Error):
        failure = Failure("source_storage_error")
    except (ValueError, TypeError, KeyError):
        failure = Failure("invalid_source_data")
    sys.stdout.buffer.write(encode(dict(apiVersion="v1", ok=False,
                                        error=dict(code=failure.code, path=failure.path))))


if __name__ == "__main__":
    main()
