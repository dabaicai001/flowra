"""Flowra SDK v1 trusted source. Local MySQL 8.0, single integer primary key."""
from bisect import bisect_right
import contextlib
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import sys
import time
import uuid

import pymysql
from pymysqlreplication import BinLogStreamReader
from pymysqlreplication.constants import BINLOG
from pymysqlreplication.event import FormatDescriptionEvent, QueryEvent, RotateEvent, XidEvent
from pymysqlreplication.row_event import DeleteRowsEvent, TableMapEvent, UpdateRowsEvent, WriteRowsEvent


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


def describe(cur, table, incremental=False):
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
    if incremental:
        require(not any(col[7] for col in columns), "generated_column_unsupported", "/config/table")
        # InnoDB cascades may modify child rows without separate row events.
        cur.execute("""SELECT 1 FROM information_schema.KEY_COLUMN_USAGE
                       WHERE TABLE_SCHEMA=DATABASE() AND BINARY TABLE_NAME=%s
                       AND REFERENCED_TABLE_NAME IS NOT NULL LIMIT 1""", (table,))
        require(not cur.fetchone(), "foreign_key_unsupported", "/config/table")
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


def plan_ranges(db, source, key, size, identity, snapshot_id, schema):
    """Durable half-open ranges with unbounded ends, including an empty table."""
    db.execute("CREATE TABLE IF NOT EXISTS plans(id TEXT PRIMARY KEY, body BLOB, digest TEXT)")
    db.execute("CREATE TABLE IF NOT EXISTS schemas(id TEXT PRIMARY KEY, body BLOB, digest TEXT)")
    db.execute("BEGIN IMMEDIATE")
    schema_body = encode(schema)
    saved_schema = db.execute("SELECT body,digest FROM schemas WHERE id=?",
                              (snapshot_id,)).fetchone()
    if saved_schema:
        require(hashlib.sha256(saved_schema[0]).hexdigest() == saved_schema[1],
                "plan_corrupt", "/input/snapshotId")
        require(saved_schema[0] == schema_body, "plan_mismatch", "/input/snapshotId")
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
    if not saved_schema:
        # Durable column contract for target connectors. Kept beside the plan
        # so old immutable plans remain readable without changing their digest.
        db.execute("INSERT INTO schemas VALUES(?,?,?)",
                   (snapshot_id, schema_body, hashlib.sha256(schema_body).hexdigest()))
    db.commit()
    return plan["cuts"], checksum


def snapshot(source, cur, profile, identity, schema, key, columns, low, snapshot_id):
    stage = Path(profile["stage"])
    require(stage.is_dir(), "stage_unavailable")
    handle = uuid.uuid4().hex
    with contextlib.closing(sqlite3.connect(stage / "snapshots.sqlite", timeout=4)) as db:
        db.execute("PRAGMA synchronous=FULL")
        cuts, checksum = plan_ranges(db, source, key, identity["shardRows"], identity, snapshot_id,
                                     schema)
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


def check_cdc(cur, cursor):
    require(cursor == "start" or re.fullmatch("[0-9a-f]{32}", cursor),
            "invalid_cdc_cursor", "/config/cdc")
    cur.execute("SELECT @@binlog_row_metadata, @@binlog_checksum, @@lower_case_table_names")
    metadata, checksum, case = cur.fetchone()
    require(metadata == "FULL", "full_metadata_required")
    require(checksum == "CRC32", "crc32_required")
    require(case == 0, "case_sensitive_names_required")


def log_ranges(cur, low, high):
    """Freeze the exact byte intervals, including intervening rotated files."""
    cur.execute("SHOW BINARY LOGS")
    ranges = []
    for name, length, *extra in cur:
        if not ranges and name != low["file"]:
            continue
        if ranges:
            prefix, number = ranges[-1][0].rsplit(".", 1)
            require(name == f"{prefix}.{int(number) + 1:06d}", "binlog_gap")
        start = 4 if ranges else low["offset"]
        end = high["offset"] if name == high["file"] else length
        require(4 <= start <= end <= length, "binlog_gap")
        require(not extra or extra[0] == "No", "encrypted_log_unsupported")
        require(len(ranges) < 64, "binlog_limit_exceeded")
        ranges.append((name, start, end))
        if name == high["file"]:
            return ranges
    raise Failure("binlog_gap")


def intervals(cur, low, high, follow):
    """Sample only committed heads. Bound the entire phase, including live polls."""
    total = 0
    deadline = None
    while True:
        for name, start, end in log_ranges(cur, low, high):
            total += end - start
            require(total <= 32 * 1024 * 1024, "binlog_limit_exceeded")
            yield name, start, end
        if deadline is None:
            deadline = time.monotonic() + follow
        if time.monotonic() >= deadline:
            return
        low = high
        while time.monotonic() < deadline and low == high:
            time.sleep(.25)
            high = position(cur)
        if low == high:
            return


def events(profile, name, start, end):
    if start == end:
        return
    settings = dict(host="127.0.0.1", port=profile["port"], user=profile["user"],
                    passwd=profile["password"], charset="utf8mb4", connect_timeout=3,
                    read_timeout=10, write_timeout=5)
    # Nonblocking dump, like mysqlbinlog. No event filters: even skipped bytes
    # from a different table must be accounted for before advancing the cursor.
    with contextlib.closing(BinLogStreamReader(
            connection_settings=settings, server_id=0, log_file=name, log_pos=start,
            resume_stream=True, blocking=False, filter_non_implemented_events=False,
            verify_checksum=True, enable_logging=False)) as stream:
        offset = start
        for event in stream:
            packet = event.packet
            if not packet.log_pos and isinstance(event, (RotateEvent, FormatDescriptionEvent)):
                # Synthetic rotate and format at the beginning of a dump.
                require(offset == start and stream.log_file == name, "binlog_gap")
                continue
            require(packet.log_pos == offset + packet.event_size and packet.log_pos <= end,
                    "binlog_gap")
            require(event._is_event_valid is True, "binlog_checksum_failed")
            offset = packet.log_pos
            yield event
            if offset == end:
                return
        raise Failure("binlog_gap")


def row_changes(event, key, cuts):
    def image(row, prefix):
        require(all(reason == "null" for reason in row[prefix + "none_sources"].values()),
                "incomplete_row_image")
        values = row[prefix + "values"]
        require(type(values[key]) is int and not any(isinstance(v, bytes) for v in values.values()),
                "invalid_row_image", "/config/table")
        return [bisect_right(cuts, values[key]), values]

    require(event.packet.event_size <= 1024 * 1024, "binlog_event_too_large")
    for row in event.rows:
        if type(event) is WriteRowsEvent:
            yield None, image(row, "")
        elif type(event) is DeleteRowsEvent:
            yield image(row, ""), None
        else:
            yield image(row, "before_"), image(row, "after_")


def merge_row(db, handle, key, before, after):
    # The low position can precede creation of the read view. Idempotent
    # delete + replace handles this overlap, even across a shard boundary.
    if before:
        db.execute("DELETE FROM cdc_rows WHERE handle=? AND pk=?",
                   (handle, str(before[1][key])))
    if after:
        db.execute("INSERT OR REPLACE INTO cdc_rows VALUES(?,?,?,?)",
                   (handle, str(after[1][key]), after[0], encode(after[1])))


def replay(db, profile, identity, schema, cuts, handle, ranges, covered):
    tx_count = change_count = total = 0
    names = [col["name"] for col in schema]
    for name, start, end in ranges:
        begun = False
        pending = False
        seq = 0
        for event in events(profile, name, start, end):
            if event.event_type in (BINLOG.GTID_LOG_EVENT, BINLOG.ANONYMOUS_GTID_LOG_EVENT):
                require(not begun and not pending, "invalid_transaction")
                pending = True
            elif isinstance(event, QueryEvent):
                # Includes DDL and statement-logged writes. Never guess whether
                # a statement affects this table by parsing SQL text.
                require(event.query == "BEGIN", "unsupported_binlog_statement", "/config/table")
                require(not begun, "invalid_transaction")
                begun = True
            elif isinstance(event, TableMapEvent):
                require(begun, "invalid_transaction")
                if (event.schema, event.table) == (identity["database"], identity["table"]):
                    require([c.name for c in event.columns] == names,
                            "binlog_schema_mismatch", "/config/table")
            elif type(event) in (WriteRowsEvent, DeleteRowsEvent, UpdateRowsEvent):
                require(begun, "invalid_transaction")
                if (event.schema, event.table) != (identity["database"], identity["table"]):
                    continue
                for before, after in row_changes(event, identity["key"], cuts):
                    data = encode(dict(before=before, after=after, timestamp=event.timestamp))
                    total += len(data)
                    change_count += 1
                    require(change_count <= 100_000 and total <= 64 * 1024 * 1024,
                            "change_limit_exceeded")
                    if covered:
                        merge_row(db, handle, identity["key"], before, after)
                    db.execute("INSERT INTO cdc_changes VALUES(?,?,?,?,?)",
                               (handle, covered, tx_count, seq, data))
                    seq += 1
            elif isinstance(event, XidEvent):
                require(begun, "invalid_transaction")
                if seq:
                    db.execute("INSERT INTO cdc_commits VALUES(?,?,?,?,?,?,?)",
                               (handle, covered, tx_count, name, event.packet.log_pos,
                                str(event.xid), seq))
                    tx_count += 1
                begun = pending = False
                seq = 0
            else:
                require(not begun and not pending and event.event_type in
                        (BINLOG.ROTATE_EVENT, BINLOG.FORMAT_DESCRIPTION_EVENT,
                         BINLOG.PREVIOUS_GTIDS_LOG_EVENT, BINLOG.STOP_EVENT),
                        "unsupported_binlog_event")
        require(not begun and not pending, "incomplete_transaction")
    return dict(transactions=tx_count, changes=change_count, position=dict(file=name, offset=end))


def load_cursor(db, cursor, identity):
    exists = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='cdc_batches'")
    require(exists.fetchone(), "cdc_cursor_missing", "/config/cdc")
    saved = db.execute("SELECT body,digest FROM cdc_batches WHERE handle=?", (cursor,)).fetchone()
    require(saved, "cdc_cursor_missing", "/config/cdc")
    require(hashlib.sha256(saved[0]).hexdigest() == saved[1], "cdc_cursor_corrupt", "/config/cdc")
    previous = json.loads(saved[0])
    require(previous["handle"] == cursor, "cdc_cursor_corrupt", "/config/cdc")
    plan = db.execute("SELECT body,digest FROM plans WHERE id=?", (previous["snapshotId"],)).fetchone()
    require(plan and hashlib.sha256(plan[0]).hexdigest() == plan[1] == previous["planDigest"],
            "plan_corrupt", "/input/snapshotId")
    saved_plan = json.loads(plan[0])
    require(saved_plan["identity"] == identity, "plan_mismatch", "/input/snapshotId")
    return previous, saved_plan["cuts"]


def cdc(source, cur, profile, identity, schema, columns, low, snapshot_id, cursor, follow):
    path = Path(profile["stage"]) / "snapshots.sqlite"
    initial = cursor == "start"
    require(initial or path.is_file(), "cdc_cursor_missing", "/config/cdc")
    handle = uuid.uuid4().hex
    key = identity["key"]
    with contextlib.closing(sqlite3.connect(path, timeout=4)) as db:
        db.execute("PRAGMA synchronous=FULL")
        db.executescript("""
            CREATE TABLE IF NOT EXISTS cdc_rows(handle TEXT, pk TEXT, shard INTEGER, data BLOB,
                PRIMARY KEY(handle,pk)) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS cdc_changes(handle TEXT, covered INTEGER, tx INTEGER,
                seq INTEGER, data BLOB, PRIMARY KEY(handle,covered,tx,seq)) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS cdc_commits(handle TEXT, covered INTEGER, tx INTEGER,
                file TEXT, offset INTEGER, xid TEXT, changes INTEGER,
                PRIMARY KEY(handle,covered,tx)) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS cdc_batches(handle TEXT PRIMARY KEY, body BLOB, digest TEXT);
        """)
        if initial:
            cuts, checksum = plan_ranges(db, source, identifier(key), identity["shardRows"],
                                         identity, snapshot_id, schema)
        with db:
            db.execute("BEGIN IMMEDIATE")
            if initial:
                query = f"SELECT {columns} FROM {identifier(identity['table'])} ORDER BY {identifier(key)}"
                total = 0
                with source.cursor(pymysql.cursors.SSDictCursor) as stream:
                    stream.execute(query)
                    for i, row in enumerate(stream):
                        total += len(encode(row))
                        require(i < 1_000_000 and total <= 128 * 1024 * 1024,
                                "snapshot_limit_exceeded", "/config/table")
                        merge_row(db, handle, key, None, [bisect_right(cuts, row[key]), row])
                high = position(cur)
                merged = replay(db, profile, identity, schema, cuts, handle,
                                intervals(cur, low, high, 0), covered=True)
                count = db.execute("SELECT count(*) FROM cdc_rows WHERE handle=?", (handle,)).fetchone()[0]
                start = merged.pop("position")
                base = dict(handle=handle, low=low, high=start, rowCount=count, merged=merged)
            else:
                previous, cuts = load_cursor(db, cursor, identity)
                require(previous["snapshotId"] == snapshot_id, "cdc_cursor_mismatch", "/config/cdc")
                checksum = previous["planDigest"]
                base, start = previous["base"], previous["position"]
            delta = replay(db, profile, identity, schema, cuts, handle,
                           intervals(cur, start, position(cur), follow), covered=False)
            metadata = dict(snapshotId=snapshot_id, handle=handle, parent=None if initial else cursor,
                            planDigest=checksum, schemaDigest=identity["schema"], table=identity["table"],
                            shardCount=len(cuts) + 1, base=base, start=start, **delta)
            db.execute("INSERT INTO cdc_batches VALUES(?,?,?)", (handle, encode(metadata), digest(metadata)))
    return {"snapshot": metadata}


def run(request):
    require(request["apiVersion"] == "v1", "unsupported_api")
    op, config, params = request["operation"], request["config"], request["input"] or {}
    table = config.get("table", "")
    cursor = config.get("cdc", "")
    follow = config["follow_seconds"]
    require(type(follow) is int and 0 <= follow <= 10 and (cursor or not follow),
            "invalid_follow_seconds", "/config/follow_seconds")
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
            if cursor:
                check_cdc(cur, cursor)
                info["rowMetadata"] = "FULL"
                info["checksum"] = "CRC32"
            if not table:
                return dict(tables(cur, params), preflight=info)
            cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            cur.execute("START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY")
            key, schema, fingerprint = describe(cur, table, incremental=bool(cursor))
            identity = dict(encoding=2 if cursor else 1, server=info["server"], database=profile["database"],
                            table=table, key=key, schema=fingerprint, shardRows=size)
            if op == "discover":
                require(not params, "invalid_input", "/input")
                if cursor and cursor != "start":
                    path = Path(profile["stage"]) / "snapshots.sqlite"
                    require(path.is_file(), "cdc_cursor_missing", "/config/cdc")
                    with contextlib.closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
                        previous, _ = load_cursor(db, cursor, identity)
                    log_ranges(cur, previous["position"], position(cur))
                    info["resume"] = previous["position"]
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
            if cursor:
                return cdc(source, cur, profile, identity, schema, columns, info["low"],
                           params["snapshotId"], cursor, follow)
            return snapshot(source, cur, profile, identity, schema, identifier(key), columns,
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
                1236: "binlog_gap", 3024: "query_timeout"}.get(error.args[0], "mysql_error")
        failure = Failure(code, "/config/table" if error.args[0] == 1146 else "/config/profile")
    except (OSError, sqlite3.Error):
        failure = Failure("source_storage_error")
    except (ValueError, TypeError, KeyError):
        failure = Failure("invalid_source_data")
    sys.stdout.buffer.write(encode(dict(apiVersion="v1", ok=False,
                                        error=dict(code=failure.code, path=failure.path))))


if __name__ == "__main__":
    main()
